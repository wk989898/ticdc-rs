impl Options {
#[cfg(test)]
    fn apply_config(&mut self, text: &str) -> Result<()> {
        self.apply_config_with_flags(text, &Default::default())
    }
}
