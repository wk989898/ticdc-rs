    use super::*;

    fn fixture() -> serde_json::Value {
        serde_json::from_str(include_str!("../../../tests/fixtures/pinned-seahash.json")).unwrap()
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
