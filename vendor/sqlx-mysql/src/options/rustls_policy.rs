use std::{fmt::Debug, sync::Arc};
use sqlx_core::{error::Error, net::tls::RustlsClientConfig};

/// Supplies fresh TLS session state for a physical MySQL connection.
pub trait MySqlRustlsPolicy: Debug + Send + Sync {
    fn prepare(&self) -> Result<Box<dyn MySqlRustlsSession>, Error>;
}

/// A prepared TLS configuration and an optional handshake validation step.
pub trait MySqlRustlsSession: Send + Sync {
    fn config(&self) -> Arc<RustlsClientConfig>;
    fn check(&self) -> Result<(), Error> { Ok(()) }
}
