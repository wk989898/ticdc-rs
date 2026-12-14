//! SCRAM conversations use AWS-LC for PBKDF2, HMAC, and server verification.
use anyhow::{bail, ensure, Result};
use aws_lc_rs::{digest, hmac, pbkdf2};
use base64::{engine::general_purpose::STANDARD, Engine};
use rand::RngCore;
use std::num::NonZeroU32;
use stringprep::tables as t;
use unicode_normalization::UnicodeNormalization;

fn decode(raw: &str) -> Result<Vec<u8>> {
    super::decode_base64(raw.as_bytes()).map_err(|error| {
        let index = match error {
            base64::DecodeError::InvalidByte(index, _)
            | base64::DecodeError::InvalidLastSymbol(index, _) => index,
            base64::DecodeError::InvalidLength(length) => length / 4 * 4,
            base64::DecodeError::InvalidPadding => raw.len().saturating_sub(1),
        };
        let index = raw
            .bytes()
            .enumerate()
            .filter(|(_, b)| !matches!(b, b'\r' | b'\n'))
            .nth(index)
            .map(|(index, _)| index)
            .unwrap_or(raw.len());
        anyhow::anyhow!("illegal base64 data at input byte {index}")
    })
}

fn prepare(raw: &[u8], field: &str) -> Result<String> {
    let text = super::super::string_options::json_string(raw);
    let mapped = text
        .chars()
        .filter(|c| !t::commonly_mapped_to_nothing(*c))
        .map(|c| {
            if t::non_ascii_space_character(c) {
                ' '
            } else {
                c
            }
        })
        .nfkc()
        .collect::<String>();
    let error = |message: &str, c: char| {
        anyhow::anyhow!(
            "Error SASLprepping {field} '{text}': {message} (rune: '\\u{:04x}')",
            c as u32
        )
    };
    if let Some(c) = mapped.chars().find(|c| {
        t::unassigned_code_point(*c)
            || t::non_ascii_space_character(*c)
            || t::ascii_control_character(*c)
            || t::non_ascii_control_character(*c)
            || t::private_use(*c)
            || t::non_character_code_point(*c)
            || t::surrogate_code(*c)
            || t::inappropriate_for_plain_text(*c)
            || t::inappropriate_for_canonical_representation(*c)
            || t::change_display_properties_or_deprecated(*c)
            || t::tagging_character(*c)
    }) {
        return Err(error("prohibited character", c));
    }
    if mapped.chars().any(t::bidi_r_or_al) {
        if let Some(c) = mapped.chars().find(|c| t::bidi_l(*c)) {
            return Err(error("BiDi string can't have runes from category L", c));
        }
        for (c, message) in [
            (
                mapped.chars().next().unwrap(),
                "BiDi string first rune must have category R or AL",
            ),
            (
                mapped.chars().next_back().unwrap(),
                "BiDi string last rune must have category R or AL",
            ),
        ] {
            if !t::bidi_r_or_al(c) {
                return Err(error(message, c));
            }
        }
    }
    Ok(mapped)
}

pub(crate) struct Conversation {
    password: String,
    nonce: String,
    bare: String,
    sha512: bool,
    server: Option<(hmac::Key, String)>,
    state: u8,
}
impl Conversation {
    pub(crate) fn new(user: &[u8], password: &[u8], sha512: bool) -> Result<Self> {
        let mut nonce = [0_u8; 24];
        rand::rng().fill_bytes(&mut nonce);
        Self::with_nonce(user, password, sha512, STANDARD.encode(nonce))
    }
    pub(super) fn with_nonce(
        user: &[u8],
        password: &[u8],
        sha512: bool,
        nonce: String,
    ) -> Result<Self> {
        let user = prepare(user, "username")?
            .replace('=', "=3D")
            .replace(',', "=2C");
        let password = prepare(password, "password")?;
        Ok(Self {
            password,
            bare: format!("n={user},r={nonce}"),
            nonce,
            sha512,
            server: None,
            state: 0,
        })
    }
    pub(crate) fn step(&mut self, challenge: &[u8]) -> Result<Vec<u8>> {
        let state = self.state;
        self.state = self.state.saturating_add(1);
        match state {
            0 => Ok(format!("n,,{}", self.bare).into_bytes()),
            1 => self.final_message(challenge),
            2 => {
                let challenge = super::super::string_options::json_string(challenge);
                let first = challenge.split(',').next().unwrap_or_default();
                if let Some(verifier) = first.strip_prefix("v=") {
                    let verifier = decode(verifier)?;
                    let (key, message) = self
                        .server
                        .take()
                        .ok_or_else(|| anyhow::anyhow!("server validation failed"))?;
                    hmac::verify(&key, message.as_bytes(), &verifier)
                        .map_err(|_| anyhow::anyhow!("server validation failed"))?;
                    Ok(Vec::new())
                } else if let Some(error) = first.strip_prefix("e=") {
                    bail!("server error: {error}")
                } else {
                    bail!("error parsing '{first}' for field 'e'")
                }
            }
            _ => bail!("Conversation already completed"),
        }
    }
    fn final_message(&mut self, challenge: &[u8]) -> Result<Vec<u8>> {
        let challenge = super::super::string_options::json_string(challenge);
        ensure!(
            !challenge.starts_with("m="),
            "SCRAM message extensions are not supported"
        );
        let fields = challenge.split(',').collect::<Vec<_>>();
        ensure!(
            fields.len() >= 3,
            "not enough fields in first server message"
        );
        let field = |index: usize, name: &str| -> Result<&str> {
            fields[index]
                .strip_prefix(&format!("{name}="))
                .ok_or_else(|| {
                    anyhow::anyhow!("error parsing '{}' for field '{name}'", fields[index])
                })
        };
        let nonce = field(0, "r")?;
        let salt = decode(field(1, "s")?)?;
        let raw_iterations = field(2, "i")?;
        let iterations = raw_iterations.parse::<i64>().map_err(|error| {
            let reason = if matches!(
                error.kind(),
                std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow
            ) {
                "value out of range"
            } else {
                "invalid syntax"
            };
            anyhow::anyhow!(
                "error parsing field 'i': strconv.Atoi: parsing {}: {reason}",
                crate::replica_validation::go_quote::quote_bytes(raw_iterations.as_bytes())
            )
        })?;
        ensure!(
            nonce.starts_with(&self.nonce),
            "server nonce did not extend client nonce"
        );
        ensure!(
            iterations >= 4096,
            "server requested too few iterations ({iterations})"
        );
        let count = u32::try_from(iterations)?;
        let mut salted = vec![0; if self.sha512 { 64 } else { 32 }];
        let algorithm = if self.sha512 {
            pbkdf2::PBKDF2_HMAC_SHA512
        } else {
            pbkdf2::PBKDF2_HMAC_SHA256
        };
        pbkdf2::derive(
            algorithm,
            NonZeroU32::new(count).unwrap(),
            &salt,
            self.password.as_bytes(),
            &mut salted,
        );
        let algorithm = if self.sha512 {
            hmac::HMAC_SHA512
        } else {
            hmac::HMAC_SHA256
        };
        let key = hmac::Key::new(algorithm, &salted);
        let client_key = hmac::sign(&key, b"Client Key");
        let stored = digest::digest(
            if self.sha512 {
                &digest::SHA512
            } else {
                &digest::SHA256
            },
            client_key.as_ref(),
        );
        let final_without_proof = format!("c=biws,r={nonce}");
        let message = format!("{},{challenge},{final_without_proof}", self.bare);
        let signature = hmac::sign(
            &hmac::Key::new(algorithm, stored.as_ref()),
            message.as_bytes(),
        );
        let proof = client_key
            .as_ref()
            .iter()
            .zip(signature.as_ref())
            .map(|(a, b)| a ^ b)
            .collect::<Vec<_>>();
        let server_key = hmac::sign(&key, b"Server Key");
        self.server = Some((hmac::Key::new(algorithm, server_key.as_ref()), message));
        Ok(format!("{final_without_proof},p={}", STANDARD.encode(proof)).into_bytes())
    }
}
