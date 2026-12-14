//! DML predicates use a complete key or a stored row image.
use super::*;

impl Table {
    pub(crate) fn dml_key_columns(&self) -> Vec<usize> {
        if !self.keyless() && !self.virtual_key() {
            return self.keys.iter().map(|(index, _)| *index).collect();
        }
        // A subset of a composite unique key need not be unique. The
        // complete stored image identifies the inputs to every virtual column.
        self.columns
            .iter()
            .enumerate()
            .filter_map(|(index, column)| (!column.virtual_generated()).then_some(index))
            .collect()
    }

    pub(crate) fn dml_key_values(&self, key: &[u8], raw: &[u8]) -> Result<Vec<String>> {
        let columns = self.dml_key_columns();
        if columns.is_empty() {
            return Ok(Vec::new());
        }
        if !self.keyless() && !self.virtual_key() {
            return self.key_values(key, raw);
        }
        ensure!(
            !raw.is_empty(),
            "a generated/keyless SQL predicate requires its complete old value"
        );
        let values = self.stored_values(key, raw)?;
        Ok(columns
            .into_iter()
            .map(|index| values[index].clone())
            .collect())
    }
}
