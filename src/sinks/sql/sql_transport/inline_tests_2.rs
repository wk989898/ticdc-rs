impl Command {
#[cfg(test)]
    pub(crate) fn pool_probe(template: &str, value: i64) -> Self {
        Self {
            literal: template.replace('?', &value.to_string()),
            template: template.into(),
            args: vec![Arg::Signed(value)],
        }
    }
}
