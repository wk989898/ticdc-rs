//! Lease transport and heartbeat work must progress while data workers are busy.
use anyhow::{anyhow, Result};
use std::sync::OnceLock;
use tokio::runtime::{Builder, Handle, Runtime};

pub(super) fn handle() -> Result<&'static Handle> {
    static IO: OnceLock<Result<Runtime, String>> = OnceLock::new();
    IO.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(2)
            .thread_name("ticdc-lease-io")
            .enable_all()
            .build()
            .map_err(|error| error.to_string())
    })
    .as_ref()
    .map(Runtime::handle)
    .map_err(|error| anyhow!("cannot start lease I/O runtime: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn lease_network_and_deadline_progress_while_the_data_worker_is_blocked() {
        let (started, ready) = tokio::sync::oneshot::channel();
        let operation = handle().unwrap().spawn(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut byte = [0];
                stream.read_exact(&mut byte).await.unwrap();
                started.send(()).unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(40)).await;
                stream.write_all(&byte).await.unwrap();
            });
            let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
            client.write_all(&[7]).await.unwrap();
            let mut byte = [0];
            tokio::time::timeout(
                std::time::Duration::from_millis(150),
                client.read_exact(&mut byte),
            )
            .await
            .unwrap()
            .unwrap();
            server.await.unwrap();
            byte[0]
        });
        ready.await.unwrap();
        // Block this single-thread data runtime beyond the network deadline.
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert_eq!(operation.await.unwrap(), 7);
    }
}
