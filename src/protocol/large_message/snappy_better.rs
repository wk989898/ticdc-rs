//! Snappy block encoding matching klauspost/compress v1.18.5 S2 Better on AMD64.
//! TiCDC applies message limits after compression, so encoder choices affect batching.
//! Port of s2/encodeblock_amd64.s and encode_go.go. See NOTICE.

/*
Copyright (c) 2011 The Snappy-Go Authors. All rights reserved.
Copyright (c) 2019 Klaus Post. All rights reserved.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are
met:

   * Redistributions of source code must retain the above copyright
notice, this list of conditions and the following disclaimer.
   * Redistributions in binary form must reproduce the above
copyright notice, this list of conditions and the following disclaimer
in the documentation and/or other materials provided with the
distribution.
   * Neither the name of Google Inc. nor the names of its
contributors may be used to endorse or promote products derived from
this software without specific prior written permission.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
"AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
(INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
*/
fn load(src: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(src[at..at + 8].try_into().unwrap())
}
fn literal(out: &mut Vec<u8>, src: &[u8]) {
    if src.is_empty() {
        return;
    }
    let n = src.len() - 1;
    if n < 60 {
        out.push((n << 2) as u8)
    } else {
        let nb = (usize::BITS - n.leading_zeros()).div_ceil(8) as usize;
        out.push(((59 + nb) << 2) as u8);
        out.extend_from_slice(&n.to_le_bytes()[..nb]);
    }
    out.extend_from_slice(src);
}
fn copy(out: &mut Vec<u8>, offset: usize, mut n: usize) {
    if offset >= 65536 {
        while n > 64 {
            out.push(255);
            out.extend_from_slice(&(offset as u32).to_le_bytes());
            n -= 64;
        }
        if n > 0 {
            out.push((((n - 1) << 2) | 3) as u8);
            out.extend_from_slice(&(offset as u32).to_le_bytes());
        }
    } else {
        while n > 64 {
            out.push(238);
            out.extend_from_slice(&(offset as u16).to_le_bytes());
            n -= 60;
        }
        if n >= 12 || offset >= 2048 {
            out.push((((n - 1) << 2) | 2) as u8);
            out.extend_from_slice(&(offset as u16).to_le_bytes());
        } else {
            out.push((((offset >> 8) << 5) | ((n - 4) << 2) | 1) as u8);
            out.push(offset as u8);
        }
    }
}
pub(super) fn encode(src: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut size = src.len();
    while size >= 128 {
        out.push((size as u8) | 128);
        size >>= 7;
    }
    out.push(size as u8);
    let prefix = out.len();
    if src.len() < 32 {
        literal(&mut out, src);
        return out;
    }
    // Match the native block-size-specific long/short hash tables and search stride.
    let (lb, sb, shift, prime, skip) = match src.len() {
        0..512 => (10, 8, 16, 0xcf1bbcdcbf9bu64, 4),
        512..4096 => (12, 10, 16, 0xcf1bbcdcbf9b, 5),
        4096..16384 => (14, 12, 16, 0xcf1bbcdcbf9b, 6),
        16384..65537 => (16, 13, 8, 0xcf1bbcdcbfa563, 7),
        _ => (17, 14, 8, 0xcf1bbcdcbfa563, 7),
    };
    let hl = |u: u64| ((u << shift).wrapping_mul(prime) >> (64 - lb)) as usize;
    let hs = |u: u64| ((u as u32).wrapping_mul(2654435761) >> (32 - sb)) as usize;
    let mut lt = vec![0u32; 1 << lb];
    let mut st = vec![0u32; 1 << sb];
    let limit = src.len() - 8;
    let dstlimit = src.len() - (src.len() >> 5) - 9;
    let mut next = 0;
    let mut s = 1;
    'outer: loop {
        let mut cand;
        let next_s;
        loop {
            let step = ((s - next) >> skip) + 1;
            let n = s + if src.len() > 65536 {
                step.min(100)
            } else {
                step
            };
            if n >= limit {
                break 'outer;
            }
            let cv = load(src, s);
            let l = hl(cv);
            let h = hs(cv);
            cand = lt[l] as usize;
            let short = st[h] as usize;
            lt[l] = s as u32;
            st[h] = s as u32;
            let lc = load(src, cand);
            let sc = load(src, short);
            if lc == cv {
                next_s = n;
                break;
            }
            if sc == cv {
                cand = short;
                next_s = n;
                break;
            }
            if lc as u32 == cv as u32 {
                next_s = n;
                break;
            }
            if sc as u32 == cv as u32 {
                let h = hl(cv >> 8);
                cand = lt[h] as usize;
                lt[h] = (s + 1) as u32;
                if load(src, cand) as u32 == (cv >> 8) as u32 {
                    s += 1;
                } else {
                    cand = short;
                }
                next_s = n;
                break;
            }
            s = n;
        }
        while cand > 0 && s > next && src[cand - 1] == src[s - 1] {
            cand -= 1;
            s -= 1;
        }
        if out.len() - prefix + s - next + 3 >= dstlimit {
            out.truncate(prefix);
            literal(&mut out, src);
            return out;
        }
        let base = s;
        let offset = base - cand;
        s += 4;
        cand += 4;
        while s < src.len() && src[s] == src[cand] {
            s += 1;
            cand += 1;
        }
        if offset > 65535 && s - base <= 5 {
            s = next_s + 1;
            if s >= limit {
                break;
            }
            continue;
        }
        literal(&mut out, &src[next..base]);
        copy(&mut out, offset, s - base);
        next = s;
        if s >= limit {
            break;
        }
        if out.len() - prefix >= dstlimit {
            out.truncate(prefix);
            literal(&mut out, src);
            return out;
        }
        let mut i0 = base + 1;
        let mut i1 = s - 2;
        let c0 = load(src, i0);
        let c1 = load(src, i1);
        lt[hl(c0)] = (i0) as u32;
        lt[hl(c1)] = (i1) as u32;
        st[hs(c0 >> 8)] = (i0 + 1) as u32;
        st[hs(c1 >> 8)] = (i1 + 1) as u32;
        let mut i2 = (i0 + i1 + 1) >> 1;
        i0 += 1;
        i1 -= 1;
        while i2 < i1 {
            lt[hl(load(src, i0))] = (i0) as u32;
            lt[hl(load(src, i2))] = (i2) as u32;
            i0 += 2;
            i2 += 2;
        }
    }
    if out.len() - prefix + src.len() - next + 3 >= dstlimit {
        out.truncate(prefix);
        literal(&mut out, src);
    } else {
        literal(&mut out, &src[next..]);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    #[test]
    fn native_table_boundaries_literals_and_long_offsets() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/snappy-better-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 69);
        for case in cases.as_array().unwrap() {
            let raw = STANDARD.decode(case["raw"].as_str().unwrap()).unwrap();
            let native = STANDARD.decode(case["encoded"].as_str().unwrap()).unwrap();
            let encoded = encode(&raw);
            assert_eq!(
                encoded, native,
                "size {} mode {}",
                case["size"], case["mode"]
            );
            assert_eq!(
                snap::raw::Decoder::new().decompress_vec(&encoded).unwrap(),
                raw
            );
        }
    }
}
