impl Connections {
#[cfg(test)]
    pub(crate) fn connected(&self) -> Option<String> {
        self.members.lock().unwrap().connected.clone()
    }
}
