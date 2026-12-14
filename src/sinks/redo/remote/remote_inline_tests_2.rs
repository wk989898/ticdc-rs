#[cfg(test)]
fn probe_test_client(store: Arc<dyn ObjectStore>) -> Client {
    Client {
        probe_store: store.clone(),
        control_store: store.clone(),
        store,
        prefix: String::new(),
        native_identity: Vec::new(),
        attributes: Attributes::new(),
        mutex: Mutex::new(()),
        probed: AtomicBool::new(false),
        catalog: Mutex::new((None, BTreeMap::new())),
    }
}
