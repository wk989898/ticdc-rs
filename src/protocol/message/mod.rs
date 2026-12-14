//! Encoded MQ record, shared by the wire protocols and transports.
mod log_info;
#[cfg(test)]
mod original_tests;
pub use log_info::{
    attach_message_log_info, build_message_log_info, set_checkpoint_message_log_info,
    set_ddl_message_log_info, CheckpointLogInfo, ColumnLogInfo, DdlLogInfo, LogValue,
    MessageLogInfo, RowLogInfo,
};

#[derive(Default)]
pub struct Message {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub claim: Option<crate::claim_check::Claim>,
    /// Kafka tombstones have a null value, distinct from an empty byte value.
    pub tombstone: bool,
    pub rows_count: i64,
    pub log_info: Option<MessageLogInfo>,
    pub callback: Option<Box<Callback>>,
}

/// A delivery callback can be reached by several acknowledgement paths but
/// belongs to exactly one message and runs at most once.
pub struct Callback(std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl Message {
    pub fn with_callback(mut self, callback: impl FnOnce() + Send + 'static) -> Self {
        self.callback = Some(Box::new(Callback(std::sync::Mutex::new(Some(Box::new(
            callback,
        ))))));
        self
    }

    pub fn acknowledge(&self) {
        if let Some(callback) = &self.callback {
            let action = callback
                .0
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
            if let Some(action) = action {
                action();
            }
        }
    }

    pub fn with_row(mut self, row: RowLogInfo) -> Self {
        self.rows_count = 1;
        let _ = attach_message_log_info(std::slice::from_mut(&mut self), &[Some(row)]);
        self
    }

    pub fn with_start_ts(mut self, ts: u64) -> Self {
        if let Some(rows) = self.log_info.as_mut().and_then(|info| info.rows.as_mut()) {
            for row in rows {
                row.start_ts = ts;
            }
        }
        if let Some(ddl) = self.log_info.as_mut().and_then(|info| info.ddl.as_mut()) {
            ddl.start_ts = ts;
        }
        self
    }

    pub fn with_ddl(mut self, query: &str, start_ts: u64, commit_ts: u64) -> Self {
        set_ddl_message_log_info(
            Some(&mut self),
            Some(&DdlLogInfo {
                query: query.into(),
                start_ts,
                commit_ts,
            }),
        );
        self
    }

    pub fn with_checkpoint(mut self, commit_ts: u64) -> Self {
        set_checkpoint_message_log_info(Some(&mut self), commit_ts);
        self
    }

    pub fn log_delivery_error(&self, transport: &str, topic: &str, error: &anyhow::Error) {
        log::error!(
            "{transport} message delivery failed topic={topic} error={error:#} message_info={}",
            serde_json::to_string(&self.log_info).unwrap_or_default()
        );
    }
}
