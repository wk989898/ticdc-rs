//! Task-scoped projection of a SQLmock plain driver error, without an errno.
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

struct Fault {
    query: String,
    message: String,
    attempts: Arc<AtomicUsize>,
}
tokio::task_local! {
    static FAULT: Fault;
}

pub(crate) async fn scope<T>(
    query: &str,
    message: &str,
    attempts: Arc<AtomicUsize>,
    future: impl std::future::Future<Output = T>,
) -> T {
    FAULT
        .scope(
            Fault {
                query: query.into(),
                message: message.into(),
                attempts,
            },
            future,
        )
        .await
}

pub(crate) fn error(query: &str) -> Option<sqlx::Error> {
    FAULT
        .try_with(|fault| {
            (fault.query == query).then(|| {
                fault.attempts.fetch_add(1, Ordering::SeqCst);
                sqlx::Error::Protocol(fault.message.clone())
            })
        })
        .ok()
        .flatten()
}
