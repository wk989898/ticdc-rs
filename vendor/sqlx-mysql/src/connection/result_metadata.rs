use super::MySqlConnection;
use crate::MySqlColumn;
use std::ops::{Deref, DerefMut};

/// Captures result columns even when the result contains no rows. Dropping the
/// guard releases metadata and disables capture, including on cancellation.
pub struct MySqlResultMetadata<'a> {
    connection: &'a mut MySqlConnection,
}
impl MySqlConnection {
    pub fn capture_result_metadata(&mut self) -> MySqlResultMetadata<'_> {
        self.inner.result_columns_capture = Some(None);
        MySqlResultMetadata { connection: self }
    }
}
impl MySqlResultMetadata<'_> {
    pub fn result_columns(&self) -> Option<&[MySqlColumn]> {
        self.connection
            .inner
            .result_columns_capture
            .as_ref()?
            .as_deref()
            .map(Vec::as_slice)
    }
}
impl Deref for MySqlResultMetadata<'_> {
    type Target = MySqlConnection;
    fn deref(&self) -> &Self::Target {
        self.connection
    }
}
impl DerefMut for MySqlResultMetadata<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection
    }
}
impl Drop for MySqlResultMetadata<'_> {
    fn drop(&mut self) {
        self.connection.inner.result_columns_capture = None;
    }
}
