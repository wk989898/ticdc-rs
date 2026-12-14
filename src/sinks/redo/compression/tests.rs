    use super::*;
    #[test]
    fn native_segments_larger_than_the_rust_segment_limit_decode_record_by_record() {
        let root = std::env::temp_dir().join(format!(
            "native-lz4-large-{}",
            super::super::archive::unique_id().unwrap()
        ));
        std::fs::create_dir(&root).unwrap();
        let source = root.join("large.log");
        let record = super::super::codec::Record::ddl(
            "db",
            "t",
            1,
            20,
            3,
            &"x".repeat(1 << 20),
            Default::default(),
        )
        .unwrap();
        let mut encoder = lz4_flex::frame::FrameEncoder::new(File::create(&source).unwrap());
        for _ in 0..65 {
            super::super::codec::write_frame(&mut encoder, &record).unwrap();
        }
        encoder.finish().unwrap();
        assert!(decode(&source, &root.join("rust.decoded")).is_err());
        let target = root.join("native.decoded");
        decode_native(&source, &target).unwrap();
        assert!(target.metadata().unwrap().len() > MAX_DECODED);
        let mut file = File::open(&target).unwrap();
        let mut count = 0;
        while let Some(decoded) = super::super::codec::read_frame(&mut file).unwrap() {
            assert_eq!(decoded.ts().unwrap(), 20);
            count += 1;
        }
        assert_eq!(count, 65);
        let size = source.metadata().unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&source)
            .unwrap()
            .set_len(size - 1)
            .unwrap();
        let broken = root.join("broken.decoded");
        assert!(decode_native(&source, &broken).is_err());
        assert!(!broken.exists());
        std::fs::remove_dir_all(root).unwrap();
    }
    fn bytes(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }
    #[test]
    fn upstream_go_streams_and_rust_frames_preserve_block_boundaries_and_bytes() {
        let root = std::env::temp_dir().join(format!(
            "ticdc-rs-lz4-{}",
            super::super::archive::unique_id().unwrap()
        ));
        std::fs::create_dir(&root).unwrap();
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/redo-lz4-native.json"))
                .unwrap();
        let mut exports = Vec::new();
        for case in cases.as_array().unwrap() {
            let pattern = bytes(case["pattern"].as_str().unwrap());
            let len = case["size"].as_u64().unwrap() as usize;
            let plain = pattern
                .iter()
                .copied()
                .cycle()
                .take(len)
                .collect::<Vec<_>>();
            let source = root.join("source");
            let target = root.join("target");
            std::fs::write(&source, bytes(case["compressed"].as_str().unwrap())).unwrap();
            decode(&source, &target).unwrap();
            assert_eq!(std::fs::read(&target).unwrap(), plain);
            std::fs::remove_file(&target).unwrap();
            let rust = Compression::Lz4.encode(plain.clone()).unwrap();
            std::fs::write(&source, &rust).unwrap();
            decode(&source, &target).unwrap();
            assert_eq!(std::fs::read(&target).unwrap(), plain);
            std::fs::remove_file(&target).unwrap();
            assert_eq!(Compression::None.encode(plain.clone()).unwrap(), plain);
            exports.push(serde_json::json!({"size":len,"pattern":case["pattern"],"compressed":rust.iter().map(|b|format!("{b:02x}")).collect::<String>()}));
        }
        if let Ok(path) = std::env::var("LZ4_RUST_FIXTURE_OUT") {
            std::fs::write(path, serde_json::to_vec(&exports).unwrap()).unwrap();
        }
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn incomplete_frames_bad_checksums_trailing_bytes_and_oversized_output_are_rejected() {
        let root = std::env::temp_dir().join(format!(
            "ticdc-rs-lz4-bad-{}",
            super::super::archive::unique_id().unwrap()
        ));
        std::fs::create_dir(&root).unwrap();
        let source = root.join("source");
        let target = root.join("target");
        let encoded = Compression::Lz4
            .encode(b"repeated native redo record".repeat(100))
            .unwrap();
        for end in 0..encoded.len() {
            std::fs::write(&source, &encoded[..end]).unwrap();
            assert!(decode(&source, &target).is_err(), "prefix {end}");
            assert!(!target.exists());
        }
        let mut wrong = encoded.clone();
        *wrong.last_mut().unwrap() ^= 1;
        std::fs::write(&source, wrong).unwrap();
        assert!(decode(&source, &target).is_err());
        assert!(!target.exists());
        let mut trailing = encoded;
        trailing.push(0);
        std::fs::write(&source, trailing).unwrap();
        assert!(decode(&source, &target).is_err());
        assert!(!target.exists());
        let info = lz4_flex::frame::FrameInfo::new().content_size(Some(MAX_DECODED + 1));
        let mut writer =
            lz4_flex::frame::FrameEncoder::with_frame_info(info, File::create(&source).unwrap());
        let block = [0; 65536];
        let mut left = MAX_DECODED + 1;
        while left > 0 {
            let n = left.min(block.len() as u64) as usize;
            writer.write_all(&block[..n]).unwrap();
            left -= n as u64;
        }
        writer.finish().unwrap();
        assert!(decode(&source, &target)
            .unwrap_err()
            .to_string()
            .contains("exceeds limit"));
        assert!(!target.exists());
        std::fs::remove_dir_all(root).unwrap();
    }
