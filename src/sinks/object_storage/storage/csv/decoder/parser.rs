//! Streaming lexer for the storage sink's quoted and backslash-escaped CSV.
use super::{failed, Result};
use std::{collections::VecDeque, io::BufRead};

pub(super) struct Parser<R> {
    input: R,
    ahead: VecDeque<u8>,
    separator: Vec<u8>,
    quote: Vec<u8>,
    terminator: Vec<u8>,
    limit: usize,
    consumed: usize,
}
#[derive(Clone, Copy)]
enum Token {
    Separator,
    Quote,
    Terminator,
}
impl<R: BufRead> Parser<R> {
    pub(super) fn new(
        input: R,
        separator: &str,
        quote: &str,
        terminator: &str,
        limit: usize,
    ) -> Result<Self> {
        if separator.is_empty()
            || limit == 0
            || [separator.len(), quote.len(), terminator.len()]
                .into_iter()
                .any(|n| n > limit)
        {
            return Err(failed("invalid CSV separator or record limit"));
        }
        Ok(Self {
            input,
            ahead: VecDeque::new(),
            separator: separator.as_bytes().to_vec(),
            quote: quote.as_bytes().to_vec(),
            terminator: terminator.as_bytes().to_vec(),
            limit,
            consumed: 0,
        })
    }
    fn fill(&mut self, length: usize) -> Result<()> {
        while self.ahead.len() < length {
            let available = self.input.fill_buf()?;
            if available.is_empty() {
                break;
            }
            let count = available.len().min(length - self.ahead.len());
            self.ahead.extend(&available[..count]);
            self.input.consume(count);
        }
        Ok(())
    }
    fn matches(&mut self, token: Token) -> Result<bool> {
        let length = match token {
            Token::Separator => self.separator.len(),
            Token::Quote => self.quote.len(),
            Token::Terminator => self.terminator.len(),
        };
        if length == 0 {
            return Ok(false);
        }
        self.fill(length)?;
        let pattern = match token {
            Token::Separator => &self.separator,
            Token::Quote => &self.quote,
            Token::Terminator => &self.terminator,
        };
        Ok(self.ahead.len() >= length
            && self
                .ahead
                .iter()
                .take(length)
                .copied()
                .eq(pattern.iter().copied()))
    }
    fn byte(&mut self) -> Result<Option<u8>> {
        self.fill(1)?;
        let value = self.ahead.pop_front();
        if value.is_some() {
            self.consumed += 1;
            if self.consumed > self.limit {
                return Err(failed("CSV record exceeds limit"));
            }
        }
        Ok(value)
    }
    fn discard(&mut self, count: usize) -> Result<()> {
        for _ in 0..count {
            self.byte()?.ok_or_else(|| failed("truncated CSV token"))?;
        }
        Ok(())
    }
    fn newline(&mut self) -> Result<usize> {
        if self.terminator.is_empty() {
            self.fill(1)?;
            return Ok(usize::from(matches!(
                self.ahead.front(),
                Some(b'\r' | b'\n')
            )));
        }
        Ok(if self.matches(Token::Terminator)? {
            self.terminator.len()
        } else {
            0
        })
    }
    // The marker is recognized from the on-disk bytes, before interpreting
    // escapes. A quoted field is always text, even when it contains the marker.
    fn null_marker(&mut self, marker: &[u8]) -> Result<bool> {
        if marker.is_empty() || marker.len() > self.limit {
            return Ok(false);
        }
        self.fill(marker.len())?;
        if !self
            .ahead
            .iter()
            .take(marker.len())
            .copied()
            .eq(marker.iter().copied())
        {
            return Ok(false);
        }
        let tail = self.separator.len().max(self.terminator.len()).max(1);
        self.fill(marker.len().saturating_add(tail))?;
        let next = self.ahead.iter().skip(marker.len());
        let boundary = next.clone().next().is_none()
            || next
                .clone()
                .take(self.separator.len())
                .copied()
                .eq(self.separator.iter().copied())
            || if self.terminator.is_empty() {
                matches!(next.clone().next(), Some(b'\r' | b'\n'))
            } else {
                next.take(self.terminator.len())
                    .copied()
                    .eq(self.terminator.iter().copied())
            };
        Ok(boundary)
    }

    fn escaped(&mut self, field: &mut Vec<u8>) -> Result<()> {
        self.discard(1)?;
        let Some(byte) = self.byte()? else {
            return Err(failed("truncated CSV escape"));
        };
        match byte {
            b'n' => field.push(b'\n'),
            b'r' => field.push(b'\r'),
            b'x' => {
                let [Some(a), Some(b)] = [self.byte()?, self.byte()?] else {
                    return Err(failed("truncated CSV hexadecimal escape"));
                };
                let high = char::from(a)
                    .to_digit(16)
                    .ok_or_else(|| failed("invalid CSV hexadecimal escape"))?;
                let low = char::from(b)
                    .to_digit(16)
                    .ok_or_else(|| failed("invalid CSV hexadecimal escape"))?;
                field.push((high * 16 + low) as u8);
            }
            other => field.push(other),
        }
        Ok(())
    }

    fn field(
        value: Vec<u8>,
        quoted: bool,
        is_null: bool,
        marker: Option<&[u8]>,
    ) -> Option<Vec<u8>> {
        let empty_null = !quoted && value.is_empty() && marker == Some(b"");
        (!is_null && !empty_null).then_some(value)
    }

    #[cfg(test)]
    pub(super) fn record(&mut self) -> Result<Option<Vec<Vec<u8>>>> {
        Ok(self
            .record_fields(None)?
            .map(|fields| fields.into_iter().map(Option::unwrap).collect()))
    }

    pub(super) fn record_fields(
        &mut self,
        marker: Option<&[u8]>,
    ) -> Result<Option<Vec<Option<Vec<u8>>>>> {
        'line: loop {
            self.consumed = 0;
            let mut fields = Vec::new();
            let mut field = Vec::new();
            let mut quoted = false;
            let mut closed_quote = false;
            let mut had_quote = false;
            let mut field_start = true;
            let mut is_null = false;
            loop {
                self.fill(1)?;
                if field_start {
                    field_start = false;
                    if let Some(marker) = marker {
                        if self.null_marker(marker)? {
                            self.discard(marker.len())?;
                            is_null = true;
                        }
                    }
                }
                if self.ahead.is_empty() {
                    if quoted {
                        return Err(failed("unterminated quoted field"));
                    }
                    if self.consumed == 0 {
                        return Ok(None);
                    }
                    fields.push(Self::field(field, closed_quote, is_null, marker));
                    return Ok(Some(fields));
                }
                if quoted {
                    if self.matches(Token::Quote)? {
                        self.discard(self.quote.len())?;
                        if self.matches(Token::Quote)? {
                            self.discard(self.quote.len())?;
                            field.extend_from_slice(&self.quote);
                        } else {
                            quoted = false;
                            closed_quote = true;
                        }
                    } else {
                        field.push(self.byte()?.unwrap());
                    }
                    continue;
                }
                let newline = self.newline()?;
                if newline > 0 {
                    self.discard(newline)?;
                    // The pinned parser skips terminated empty/whitespace-only
                    // lines, but retains an unterminated final whitespace row.
                    if !is_null
                        && fields.is_empty()
                        && !had_quote
                        && std::str::from_utf8(&field).is_ok_and(|v| v.trim().is_empty())
                    {
                        continue 'line;
                    }
                    fields.push(Self::field(field, closed_quote, is_null, marker));
                    return Ok(Some(fields));
                }
                if self.matches(Token::Separator)? {
                    self.discard(self.separator.len())?;
                    fields.push(Self::field(
                        std::mem::take(&mut field),
                        closed_quote,
                        is_null,
                        marker,
                    ));
                    closed_quote = false;
                    field_start = true;
                    is_null = false;
                    continue;
                }
                if self.matches(Token::Quote)? {
                    if !field.is_empty() || closed_quote {
                        return Err(failed("unexpected quote field"));
                    }
                    self.discard(self.quote.len())?;
                    quoted = true;
                    had_quote = true;
                    continue;
                }
                if closed_quote {
                    return Err(failed("unexpected quote field"));
                }
                if self.quote.is_empty() && self.ahead.front() == Some(&b'\\') {
                    self.escaped(&mut field)?;
                } else {
                    field.push(self.byte()?.unwrap());
                }
            }
        }
    }
}
