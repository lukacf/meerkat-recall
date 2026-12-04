//! SHA-256 for bulk evidence digests.
//!
//! `ring` uses the CPU's SHA-256 instructions. The `sha2` crate's default
//! aarch64 build is the portable software implementation. Digests are equal.

/// Incremental SHA-256 over bulk data.
pub struct Sha256Stream(ring::digest::Context);

impl Default for Sha256Stream {
    fn default() -> Self {
        Self(ring::digest::Context::new(&ring::digest::SHA256))
    }
}

impl Sha256Stream {
    /// Append `data` to the digest input.
    pub fn update(&mut self, data: impl AsRef<[u8]>) {
        self.0.update(data.as_ref());
    }

    /// Lowercase hexadecimal digest.
    #[must_use]
    pub fn hex(self) -> String {
        hex::encode(self.0.finish())
    }
}

/// Lowercase hexadecimal SHA-256 of `data`.
#[must_use]
pub fn sha256_hex(data: impl AsRef<[u8]>) -> String {
    hex::encode(ring::digest::digest(&ring::digest::SHA256, data.as_ref()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn hardware_digest_equals_sha2() {
        let mut data = Vec::new();
        for length in [0_usize, 1, 55, 56, 63, 64, 65, 1000, 1 << 20] {
            data.resize(length, 0);
            for (index, byte) in data.iter_mut().enumerate() {
                *byte = u8::try_from((index * 31 + length) % 251).unwrap_or(0);
            }
            let expected = hex::encode(Sha256::digest(&data));
            assert_eq!(sha256_hex(&data), expected);
            let mut stream = Sha256Stream::default();
            for chunk in data.chunks(97) {
                stream.update(chunk);
            }
            assert_eq!(stream.hex(), expected);
        }
    }
}
