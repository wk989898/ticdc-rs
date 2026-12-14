    use super::*;

    #[test]
    fn native_header_key_and_both_values_use_strict_threshold() {
        let row = super::super::EventRow {
            key: vec![1; 11],
            value: vec![2; 50],
            old_value: vec![3; 100],
            ..Default::default()
        };
        let mut spec = Spec {
            enable_zstd_compression: true,
            compression_threshold: 201,
            ..Default::default()
        };
        assert!(!spec.compress(&row));
        spec.compression_threshold = 200;
        assert!(spec.compress(&row));
        spec.compression_threshold = -1;
        assert!(spec.compress(&row));
        spec.enable_zstd_compression = false;
        assert!(!spec.compress(&row));
    }
