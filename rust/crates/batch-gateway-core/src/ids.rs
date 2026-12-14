//! Random identifier generation.
//!
//! Public identifiers and private storage keys are 128 random bits rendered as
//! 32 lowercase hex characters, drawn from a [`RandomSource`].

use std::fmt;

/// Number of random bytes in one identifier.
const TOKEN_BYTES: usize = 16;

/// Number of hex characters in one identifier.
pub const TOKEN_HEX_LEN: usize = TOKEN_BYTES * 2;

/// A cryptographically secure source of random bytes.
pub trait RandomSource: fmt::Debug + Send + Sync {
    /// Fill `buf` with random bytes.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] when the generator cannot supply bytes.
    fn fill(&self, buf: &mut [u8]) -> Result<(), RandomError>;
}

/// The OpenSSL public CSPRNG (`RAND_bytes`).
#[derive(Clone, Copy, Debug, Default)]
pub struct OpensslRandom;

impl RandomSource for OpensslRandom {
    fn fill(&self, buf: &mut [u8]) -> Result<(), RandomError> {
        openssl::rand::rand_bytes(buf).map_err(RandomError)
    }
}

/// The random generator could not supply bytes.
#[derive(Debug, thiserror::Error)]
#[error("random generator failed")]
pub struct RandomError(#[source] pub openssl::error::ErrorStack);

/// Draw 128 random bits and render them as 32 lowercase hex characters.
///
/// # Errors
///
/// Returns [`RandomError`] when the generator cannot supply bytes.
pub fn random_token(random: &dyn RandomSource) -> Result<String, RandomError> {
    let mut bytes = [0_u8; TOKEN_BYTES];
    random.fill(&mut bytes)?;
    Ok(hex(&bytes))
}

/// Whether `value` is exactly [`TOKEN_HEX_LEN`] lowercase hex characters.
#[must_use]
pub fn is_token(value: &str) -> bool {
    value.len() == TOKEN_HEX_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Whether a public identifier suffix is a canonical lowercase UUID written by Go.
/// Private storage and dispatch tokens continue to require [`is_token`].
#[must_use]
pub fn is_go_uuid(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
            }
        })
}

/// Lowercase hex ASCII byte for a 4-bit nibble (`0..16`).
#[inline]
pub(crate) const fn hex_nibble(nibble: u8) -> u8 {
    if nibble < 10 {
        b'0' + nibble
    } else {
        b'a' + (nibble - 10)
    }
}

/// Append `bytes` as lowercase hex characters to `out`.
pub(crate) fn push_hex(out: &mut String, bytes: &[u8]) {
    out.reserve(bytes.len().saturating_mul(2));
    for &byte in bytes {
        out.push(char::from(hex_nibble(byte >> 4)));
        out.push(char::from(hex_nibble(byte & 0x0f)));
    }
}

/// Render bytes as lowercase hex.
pub(crate) fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    push_hex(&mut out, bytes);
    out
}

#[cfg(test)]
mod tests {
    use crate::ids::{OpensslRandom, TOKEN_HEX_LEN, hex, is_token, random_token};

    #[test]
    fn go_uuids_are_accepted_only_as_public_identifiers() {
        for (value, valid) in [
            ("01234567-89ab-4def-8123-456789abcdef", true),
            ("0123456789ab4def8123456789abcdef", false),
            ("01234567-89AB-4def-8123-456789abcdef", false),
            ("../34567-89ab-4def-8123-456789abcdef", false),
        ] {
            assert_eq!(super::is_go_uuid(value), valid);
            if valid {
                assert!(!super::is_token(value));
                assert!(
                    format!("file_{value}")
                        .parse::<crate::files::model::FileId>()
                        .is_ok()
                );
                assert!(
                    format!("batch_{value}")
                        .parse::<crate::batches::model::BatchId>()
                        .is_ok()
                );
            }
        }
    }

    #[test]
    fn tokens_are_fresh_lowercase_hex() {
        let first = random_token(&OpensslRandom).unwrap();
        let second = random_token(&OpensslRandom).unwrap();
        assert_eq!(first.len(), TOKEN_HEX_LEN);
        assert!(is_token(&first), "{first}");
        assert_ne!(first, second);
    }

    #[test]
    fn hex_is_zero_padded_lowercase() {
        assert_eq!(hex(&[0x00, 0x0f, 0xa5, 0xff]), "000fa5ff");
        assert_eq!(hex(&[]), "");
    }

    #[test]
    fn is_token_requires_exact_lowercase_hex() {
        assert!(is_token(&"0".repeat(32)));
        assert!(is_token("0123456789abcdef0123456789abcdef"));
        for bad in [
            String::new(),
            "0".repeat(31),
            "0".repeat(33),
            "0123456789ABCDEF0123456789abcdef".to_owned(),
            "g123456789abcdef0123456789abcdef".to_owned(),
            "-123456789abcdef0123456789abcdef".to_owned(),
        ] {
            assert!(!is_token(&bad), "{bad}");
        }
    }
}
