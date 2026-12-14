    use super::super::index::tests::Fixture;
    use super::*;

    fn command(fixture: &Fixture) -> Command {
        let coverage = fixture
            .receipt
            .coverage(&fixture.location, &fixture.fact, &fixture.meta)
            .unwrap();
        Command {
            fact_key: fixture.receipt.fact_key.clone(),
            fact_revision: fixture.receipt.fact_revision,
            target: coverage.target,
            uri: fixture.location.uri.clone(),
        }
    }

    #[test]
    fn durable_recovery_reuses_bytes_without_lending_the_old_physical_close_permission() {
        let fixture = Fixture::new();
        record(&fixture.location, &fixture.fact, &fixture.receipt).unwrap();
        let value = journal(
            &fixture.location,
            &path(&fixture.location, &fixture.receipt).unwrap(),
            &fixture.meta,
        )
        .unwrap();
        let mut next = command(&fixture);
        next.target.revision += 10;
        next.target.instance += 5;
        next.target.work.parent_epoch += 10;
        let (coverage, retention) = recover(
            &fixture.location,
            &fixture.meta,
            &fixture.fact,
            &next,
            &value,
        )
        .unwrap();
        assert_ne!(coverage.target.instance, next.target.instance);
        assert!(coverage
            .verify(&fixture.location, &next, &fixture.fact, &fixture.meta)
            .is_err());
        drop(retention);
        assert!(coverage.path(&fixture.root).unwrap().exists());
        forget(&fixture.location, &fixture.receipt).unwrap();
        assert!(!path(&fixture.location, &fixture.receipt).unwrap().exists());
        assert!(coverage.path(&fixture.root).unwrap().exists());
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn changed_fact_revision_and_corrupt_bytes_cannot_be_recovered() {
        let fixture = Fixture::new();
        record(&fixture.location, &fixture.fact, &fixture.receipt).unwrap();
        let value = journal(
            &fixture.location,
            &path(&fixture.location, &fixture.receipt).unwrap(),
            &fixture.meta,
        )
        .unwrap();
        let mut next = command(&fixture);
        next.fact_revision += 1;
        assert!(recover(
            &fixture.location,
            &fixture.meta,
            &fixture.fact,
            &next,
            &value
        )
        .is_err());
        next.fact_revision -= 1;
        let certificate = fixture
            .receipt
            .scope
            .directory(&fixture.root)
            .unwrap()
            .join("coverage.json");
        fs::write(&certificate, b"corrupt").unwrap();
        assert!(recover(
            &fixture.location,
            &fixture.meta,
            &fixture.fact,
            &next,
            &value
        )
        .is_err());
        assert!(path(&fixture.location, &fixture.receipt).unwrap().exists());
        fs::remove_dir_all(fixture.root).unwrap();
    }

    #[test]
    fn bounded_scanner_keeps_its_position_across_uncommitted_slots() {
        let fixture = Fixture::new();
        let root = directory(&fixture.location, &fixture.meta.id);
        let mut expected = std::collections::BTreeSet::new();
        for n in 0..80 {
            let folder = root.join(format!("{n:064x}"));
            parents(&fixture.root, &folder, true).unwrap();
            let file = folder.join(format!("{n:064x}.json"));
            fs::write(&file, b"uncommitted").unwrap();
            expected.insert(file);
        }
        let mut scanner = Scanner::default();
        let mut observed = std::collections::BTreeSet::new();
        for _ in 0..200 {
            if let Some(file) = scanner.next(&root).unwrap() {
                observed.insert(file);
            }
        }
        assert_eq!(observed, expected);
        fs::remove_dir_all(fixture.root).unwrap();
    }
