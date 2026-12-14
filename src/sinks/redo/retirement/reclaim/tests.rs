    use super::super::index::tests::Fixture;
    use super::*;

    #[test]
    fn committed_cleanup_preserves_published_files_and_recovers_partial_private_deletion() {
        let mut fixture = Fixture::new();
        fixture.meta.resolved = fixture.fact.drop_ts;
        let marker = prepare(
            &fixture.location,
            &fixture.receipt,
            &fixture.fact,
            &fixture.meta,
        )
        .unwrap();
        let directory = fixture.receipt.scope.directory(&fixture.root).unwrap();
        let manifest: Manifest =
            serde_json::from_slice(&read(&directory.join(MANIFEST), MAX_MANIFEST).unwrap())
                .unwrap();
        let (name, digest) = manifest.pending.iter().next().unwrap();
        let native = name.strip_suffix(".pending").unwrap();
        let payload = fs::read(directory.join(native)).unwrap();
        fs::write(fixture.root.join(name), &payload).unwrap();
        fs::write(fixture.root.join(native), &payload).unwrap();
        remove_matching(&directory.join(native), digest).unwrap();
        remove_files(&fixture.location, &marker, &fixture.fact, &fixture.meta).unwrap();
        assert!(!directory.exists() && !fixture.root.join(name).exists());
        assert_eq!(fs::read(fixture.root.join(native)).unwrap(), payload);
        remove_files(&fixture.location, &marker, &fixture.fact, &fixture.meta).unwrap();
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn unpublished_or_foreign_lifecycle_cannot_start_cleanup() {
        let fixture = Fixture::new();
        assert!(prepare(
            &fixture.location,
            &fixture.receipt,
            &fixture.fact,
            &fixture.meta
        )
        .is_err());
        let mut meta = fixture.meta.clone();
        meta.resolved = fixture.fact.drop_ts;
        meta.id = uuid::Uuid::new_v4().to_string();
        assert!(prepare(&fixture.location, &fixture.receipt, &fixture.fact, &meta).is_err());
        let directory = fixture.receipt.scope.directory(&fixture.root).unwrap();
        assert!(directory.join("coverage.json").exists() && !directory.join(MANIFEST).exists());
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn unknown_or_changed_private_files_block_reclamation() {
        let mut fixture = Fixture::new();
        fixture.meta.resolved = fixture.fact.drop_ts;
        let marker = prepare(
            &fixture.location,
            &fixture.receipt,
            &fixture.fact,
            &fixture.meta,
        )
        .unwrap();
        let directory = fixture.receipt.scope.directory(&fixture.root).unwrap();
        fs::write(directory.join("successor"), b"foreign").unwrap();
        assert!(remove_files(&fixture.location, &marker, &fixture.fact, &fixture.meta).is_err());
        assert_eq!(fs::read(directory.join("successor")).unwrap(), b"foreign");
        fs::remove_file(directory.join("successor")).unwrap();
        let manifest: Manifest =
            serde_json::from_slice(&read(&directory.join(MANIFEST), MAX_MANIFEST).unwrap())
                .unwrap();
        let name = manifest
            .pending
            .keys()
            .next()
            .unwrap()
            .strip_suffix(".pending")
            .unwrap();
        fs::write(directory.join(name), b"changed").unwrap();
        assert!(remove_files(&fixture.location, &marker, &fixture.fact, &fixture.meta).is_err());
        assert_eq!(fs::read(directory.join(name)).unwrap(), b"changed");
        fs::remove_dir_all(fixture.root).unwrap();
    }
