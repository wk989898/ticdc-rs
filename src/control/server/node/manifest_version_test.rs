use super::*;

fn fixture(version: u32) -> Manifest {
    Manifest {
        sorter_txn: false,
        scoped_identity_version: None,
        gc_keyspaces: BTreeSet::new(),
        version,
        controller_id: "manifest-version-regression".into(),
        binding: Binding {
            kernel: crate::kernel::Kind::compiled(),
            upstream: "mysql://root@source:4000".into(),
            downstream: "mysql://root@target:3306".into(),
            pd: "http://pd:2379".into(),
            status: "http://source:10080".into(),
            cluster_id: 17,
            cdc_cluster_id: "manifest-version-regression".into(),
        },
        feeds: BTreeMap::new(),
    }
}

#[test]
fn startup_admits_original_and_migrated_manifests_through_both_checks() {
    for version in [1, 2] {
        let manifest = fixture(version);
        let bytes = serde_json::to_vec(&manifest).unwrap();
        validate_binding(&bytes, &manifest.binding).unwrap();
        manifest.validate_binding(&manifest.binding).unwrap();
        // The startup check must only validate, without changing persisted state.
        let decoded: Manifest = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.version, version);
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
    }
}

#[test]
fn startup_rejects_unknown_versions_malformed_state_and_changed_bindings() {
    for version in [0, 3, u32::MAX] {
        let manifest = fixture(version);
        assert!(
            validate_binding(&serde_json::to_vec(&manifest).unwrap(), &manifest.binding).is_err()
        );
        assert!(manifest.validate_binding(&manifest.binding).is_err());
    }
    for version in [1, 2] {
        let manifest = fixture(version);
        let bytes = serde_json::to_vec(&manifest).unwrap();
        for field in [
            "cluster",
            "cdc_cluster",
            "upstream",
            "downstream",
            "pd",
            "status",
            "kernel",
        ] {
            let mut changed = manifest.binding.clone();
            match field {
                "cluster" => changed.cluster_id += 1,
                "cdc_cluster" => changed.cdc_cluster_id.push_str("-other"),
                "upstream" => changed.upstream.push_str("-other"),
                "downstream" => changed.downstream.push_str("-other"),
                "pd" => changed.pd.push_str("-other"),
                "status" => changed.status.push_str("-other"),
                _ => {
                    changed.kernel = if changed.kernel.classic() {
                        crate::kernel::Kind::Nextgen
                    } else {
                        crate::kernel::Kind::Classic
                    }
                }
            }
            assert!(
                validate_binding(&bytes, &changed).is_err(),
                "{version}: {field}"
            );
            assert!(
                manifest.validate_binding(&changed).is_err(),
                "{version}: {field}"
            );
        }
        let mut unknown = serde_json::to_value(&manifest).unwrap();
        unknown["unknown_control_field"] = serde_json::json!(true);
        assert!(
            validate_binding(&serde_json::to_vec(&unknown).unwrap(), &manifest.binding).is_err()
        );
        assert!(validate_binding(b"{", &manifest.binding).is_err());
    }
}
