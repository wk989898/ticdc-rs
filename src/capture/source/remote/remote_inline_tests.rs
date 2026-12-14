impl Publisher {
#[cfg(test)]
    fn legacy(sender: mpsc::Sender<std::result::Result<Bytes, std::io::Error>>) -> Self {
        Self::new(sender, String::new(), None)
    }
}
