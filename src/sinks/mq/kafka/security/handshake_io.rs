//! Sarama arms read and write socket deadlines together for the first TLS write.
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    time::{sleep_until, Instant, Sleep},
};

pub(super) struct HandshakeIo {
    stream: TcpStream,
    read: Option<Pin<Box<Sleep>>>,
    write: Option<Pin<Box<Sleep>>>,
}
impl HandshakeIo {
    pub(super) fn new(stream: TcpStream, read: Instant, write: Instant) -> Self {
        Self {
            stream,
            read: Some(Box::pin(sleep_until(read))),
            write: Some(Box::pin(sleep_until(write))),
        }
    }
    pub(super) fn disarm(&mut self) {
        self.read = None;
        self.write = None;
    }
    fn expired(clock: &mut Option<Pin<Box<Sleep>>>, cx: &mut Context<'_>) -> bool {
        clock
            .as_mut()
            .is_some_and(|clock| clock.as_mut().poll(cx).is_ready())
    }
    fn timeout() -> io::Error {
        io::Error::new(io::ErrorKind::TimedOut, "Kafka TLS socket deadline elapsed")
    }
}
impl AsyncRead for HandshakeIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if Self::expired(&mut this.read, cx) {
            return Poll::Ready(Err(Self::timeout()));
        }
        Pin::new(&mut this.stream).poll_read(cx, buffer)
    }
}
impl AsyncWrite for HandshakeIo {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if Self::expired(&mut this.write, cx) {
            return Poll::Ready(Err(Self::timeout()));
        }
        Pin::new(&mut this.stream).poll_write(cx, buffer)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if Self::expired(&mut this.write, cx) {
            return Poll::Ready(Err(Self::timeout()));
        }
        Pin::new(&mut this.stream).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}
