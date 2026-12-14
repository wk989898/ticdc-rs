impl Controller {
#[cfg(test)]
    pub(super) fn generation(&self, id: u64) -> u64 {
        self.cursor(id).0
    }
    #[cfg(test)]
    pub(super) fn release_for_test(&self, id: u64) {
        let mut state = self.0.state.lock().unwrap();
        Self::release(&mut state, id, Instant::now());
        self.update_feedback(&mut state, Some(id));
    }
}
