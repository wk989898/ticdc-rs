impl Column {
#[cfg(test)]
    fn key_literal(&self, text: &str) -> Result<String> {
        self.key_literal_using(text, &mut |_, value| Ok(value.into()))
    }
}
