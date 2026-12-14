//! One immutable parsed schema shared by clones with the same fingerprint.
use super::*;

pub(super) struct Parsed {
    fingerprint: String,
    schema: Value,
}

impl Table {
    pub(super) fn unique_index_schema(&self) -> Result<Cow<'_, Value>> {
        if let Some(parsed) = self.unique_schema.get() {
            return if parsed.fingerprint == self.fingerprint {
                Ok(Cow::Borrowed(&parsed.schema))
            } else {
                // Public metadata may change on a clone. A different schema
                // keeps the original parsing and error behavior, without
                // replacing another clone's immutable cached value.
                Ok(Cow::Owned(serde_json::from_str(&self.fingerprint)?))
            };
        }
        let parsed = Parsed {
            fingerprint: self.fingerprint.clone(),
            schema: serde_json::from_str(&self.fingerprint)?,
        };
        match self.unique_schema.set(parsed) {
            Ok(()) => Ok(Cow::Borrowed(&self.unique_schema.get().unwrap().schema)),
            // Another clone may have initialized a different fingerprint.
            Err(parsed) => Ok(Cow::Owned(parsed.schema)),
        }
    }
}
