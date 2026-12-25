//! The pinned Go SeaHash checksum, including its streaming and byte-order API.
//!
//! This is a non-cryptographic hash. In particular, `sum` writes its argument to
//! the current state; it does not append the checksum to an output prefix.

pub const SIZE: usize = 8;
pub const BLOCK_SIZE: usize = 8;
const SEEDS: [u64; 4] = [
    0x16f11fe89b0d677c,
    0xb480a793d8e6c86c,
    0x6fe2e5aaf078ebc9,
    0x14f994a4c5259381,
];

pub struct Hasher {
    state: [u64; 4],
    input_size: u64,
    buffered: usize,
    buffer: [u8; BLOCK_SIZE],
}

impl Default for Hasher {
    fn default() -> Self {
        Self::new()
    }
}

impl Hasher {
    pub fn new() -> Self {
        Self {
            state: SEEDS,
            input_size: 0,
            buffered: 0,
            buffer: [0; BLOCK_SIZE],
        }
    }

    pub fn reset(&mut self) {
        self.state = SEEDS;
        self.input_size = 0;
        self.buffered = 0;
    }

    pub fn size(&self) -> usize {
        SIZE
    }

    pub fn block_size(&self) -> usize {
        BLOCK_SIZE
    }

    pub fn write(&mut self, mut data: &[u8]) -> usize {
        let size = data.len();
        self.input_size = self.input_size.wrapping_add(size as u64);
        if self.buffered > 0 {
            let taken = data.len().min(BLOCK_SIZE - self.buffered);
            self.buffer[self.buffered..self.buffered + taken].copy_from_slice(&data[..taken]);
            self.buffered += taken;
            if self.buffered < BLOCK_SIZE {
                return size;
            }
            update(&mut self.state, u64::from_le_bytes(self.buffer));
            self.buffered = 0;
            data = &data[taken..];
        }
        let mut chunks = data.chunks_exact(BLOCK_SIZE);
        for chunk in &mut chunks {
            update(
                &mut self.state,
                u64::from_le_bytes(chunk.try_into().unwrap()),
            );
        }
        let remainder = chunks.remainder();
        self.buffer[..remainder.len()].copy_from_slice(remainder);
        self.buffered = remainder.len();
        size
    }

    /// Return the checksum without consuming or changing a partial word.
    pub fn sum64(&self) -> u64 {
        let mut state = self.state;
        if self.buffered > 0 {
            let mut word = [0; BLOCK_SIZE];
            word[..self.buffered].copy_from_slice(&self.buffer[..self.buffered]);
            update(&mut state, u64::from_le_bytes(word));
        }
        diffuse(
            state
                .into_iter()
                .fold(self.input_size, |value, part| value ^ part),
        )
    }

    /// Write `data` and return the checksum as eight little-endian bytes.
    pub fn sum(&mut self, data: &[u8]) -> [u8; SIZE] {
        self.write(data);
        self.sum64().to_le_bytes()
    }
}

pub fn sum(data: &[u8]) -> [u8; SIZE] {
    Hasher::new().sum(data)
}

pub fn sum64(data: &[u8]) -> u64 {
    let mut hasher = Hasher::new();
    hasher.write(data);
    hasher.sum64()
}

fn update(state: &mut [u64; 4], word: u64) {
    let next = diffuse(state[0] ^ word);
    state.rotate_left(1);
    state[3] = next;
}

fn diffuse(mut value: u64) -> u64 {
    value = value.wrapping_mul(0x6eed0e9da4d94a4f);
    value ^= (value >> 32) >> (value >> 60);
    value.wrapping_mul(0x6eed0e9da4d94a4f)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> serde_json::Value {
        serde_json::from_str(include_str!("../../tests/fixtures/pinned-seahash.json")).unwrap()
    }

    fn hex(data: &[u8]) -> String {
        data.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    #[test]
    fn pinned_go_example_sum() {
        assert_eq!(hex(&sum(b"to be or not to be")), "75e54a6f823a991b");
    }

    #[test]
    fn pinned_go_example_new() {
        let mut hasher = Hasher::new();
        assert_eq!(hasher.write(b"to be or not to be"), 18);
        assert_eq!(format!("{:x}", hasher.sum64()), "1b993a826f4ae575");
    }

    #[test]
    fn pinned_go_example_sum64() {
        assert_eq!(
            format!("{:x}", sum64(b"to be or not to be")),
            "1b993a826f4ae575"
        );
    }

    #[test]
    fn pinned_go_hash_sizes() {
        let hasher = Hasher::new();
        assert_eq!(hasher.size(), 8);
        assert_eq!(hasher.block_size(), 8);
    }

    #[test]
    fn pinned_go_streaming_random_fragments() {
        let fixture = fixture();
        let input = fixture["random_input"].as_str().unwrap().as_bytes();
        let fragments = fixture["fragments"].as_array().unwrap();
        assert_eq!(fragments.len(), 1000);
        for (seed, fragments) in fragments.iter().enumerate() {
            let mut hasher = Hasher::new();
            let mut cursor = 0;
            for length in fragments.as_array().unwrap() {
                let length = length.as_u64().unwrap() as usize;
                assert_eq!(hasher.write(&input[cursor..cursor + length]), length);
                let _ = hasher.sum64();
                cursor += length;
            }
            assert_eq!(cursor, input.len());
            assert_eq!(
                hex(&hasher.sum(&[])),
                fixture["random_expected"],
                "seed {seed}"
            );
        }
    }

    #[test]
    fn pinned_go_binary_boundaries_reset_and_sum_append() {
        let fixture = fixture();
        let vectors = fixture["vectors"].as_array().unwrap();
        assert_eq!(vectors.len(), 258);
        for vector in vectors {
            let encoded = vector["input"].as_str().unwrap();
            let input = (0..encoded.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&encoded[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(format!("{:016x}", sum64(&input)), vector["sum64"]);
            assert_eq!(hex(&sum(&input)), vector["sum"]);
            let mut hasher = Hasher::new();
            for split in 0..=input.len() {
                hasher.reset();
                hasher.write(&input[..split]);
                let _ = hasher.sum64();
                hasher.write(&[]);
                hasher.write(&input[split..]);
                assert_eq!(format!("{:016x}", hasher.sum64()), vector["sum64"]);
                assert_eq!(
                    hex(&hasher.sum(&[0, 255, 128, 1, 2, 3, 4, 5, 6])),
                    vector["appended_sum"]
                );
                assert_eq!(format!("{:016x}", hasher.sum64()), vector["after_sum64"]);
            }
        }
    }
}
