//! Opt-in deadlines: each successful read starts a new idle interval, while
//! a physical packet write has one deadline across partial socket writes.
use std::{
    future::Future,
    io,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use futures_core::future::BoxFuture;
use sqlx_core::{io::ReadBuf, net::Socket};

pub(super) fn timed_out() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "MySQL socket I/O deadline exceeded",
    )
}

#[derive(Debug)]
pub struct ExecutionTimeout;
impl std::fmt::Display for ExecutionTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MySQL execution context deadline exceeded")
    }
}
impl std::error::Error for ExecutionTimeout {}
pub(super) fn execution_timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, ExecutionTimeout)
}

pub(super) async fn limit<F: Future>(at: Option<Instant>, future: F) -> io::Result<F::Output> {
    let Some(at) = at else {
        return Ok(future.await);
    };
    let remaining = at
        .checked_duration_since(Instant::now())
        .ok_or_else(execution_timed_out)?;
    if remaining.is_zero() {
        return Err(execution_timed_out());
    }
    sqlx_core::rt::timeout(remaining, future)
        .await
        .map_err(|_| execution_timed_out())
}

pub(crate) struct Idle {
    timeout: Option<Duration>,
    at: Option<Instant>,
    // Socket requires Sync; only the mutable socket owner polls this timer.
    timer: Option<Mutex<BoxFuture<'static, ()>>>,
}
impl Idle {
    pub(super) fn new(timeout: Option<Duration>) -> Self {
        Self {
            timeout,
            at: None,
            timer: None,
        }
    }
    fn start(&mut self) -> io::Result<()> {
        if let Some(timeout) = self.timeout {
            let at = *self.at.get_or_insert_with(|| Instant::now() + timeout);
            if Instant::now() >= at {
                return Err(timed_out());
            }
        }
        Ok(())
    }
    pub(super) fn reset(&mut self) {
        self.at = None;
        self.timer = None;
    }
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Some(at) = self.at else {
            return Poll::Pending;
        };
        let Some(remaining) = at.checked_duration_since(Instant::now()) else {
            return Poll::Ready(Err(timed_out()));
        };
        let timer = self
            .timer
            .get_or_insert_with(|| Mutex::new(Box::pin(sqlx_core::rt::sleep(remaining))));
        match timer.get_mut().unwrap().as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(timed_out())),
            Poll::Pending => Poll::Pending,
        }
    }
}

pub(super) struct DeadlineSocket<S> {
    socket: Option<S>,
    read: Idle,
    write: WriteClock,
}
pub(crate) type WriteClock = Arc<Mutex<Idle>>;
impl<S> DeadlineSocket<S> {
    pub(super) fn new(socket: S, read: Option<Duration>, write: WriteClock) -> Self {
        Self {
            socket: Some(socket),
            read: Idle::new(read),
            write,
        }
    }
    fn broken() -> io::Error {
        io::Error::new(
            io::ErrorKind::BrokenPipe,
            "MySQL socket was closed after timeout",
        )
    }
    fn check<T>(&mut self, result: io::Result<T>) -> io::Result<T> {
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == io::ErrorKind::TimedOut)
        {
            self.socket.take();
        }
        result
    }
}
impl<S: Socket> Socket for DeadlineSocket<S> {
    fn try_read(&mut self, buf: &mut dyn ReadBuf) -> io::Result<usize> {
        let result = self
            .read
            .start()
            .and_then(|()| self.socket.as_mut().ok_or_else(Self::broken)?.try_read(buf));
        if !result
            .as_ref()
            .is_err_and(|e| e.kind() == io::ErrorKind::WouldBlock)
        {
            self.read.reset();
        }
        self.check(result)
    }
    fn try_write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let result = self.write.lock().unwrap().start().and_then(|()| {
            self.socket
                .as_mut()
                .ok_or_else(Self::broken)?
                .try_write(buf)
        });
        self.check(result)
    }
    fn poll_read_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Poll::Ready(result) = self.read.poll(cx) {
            return Poll::Ready(self.check(result));
        }
        self.socket.as_mut().map_or_else(
            || Poll::Ready(Err(Self::broken())),
            |s| s.poll_read_ready(cx),
        )
    }
    fn poll_write_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let deadline = self.write.lock().unwrap().poll(cx);
        if let Poll::Ready(result) = deadline {
            return Poll::Ready(self.check(result));
        }
        self.socket.as_mut().map_or_else(
            || Poll::Ready(Err(Self::broken())),
            |s| s.poll_write_ready(cx),
        )
    }
    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.socket
            .as_mut()
            .map_or_else(|| Poll::Ready(Err(Self::broken())), |s| s.poll_flush(cx))
    }
    fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.socket
            .as_mut()
            .map_or(Poll::Ready(Ok(())), |s| s.poll_shutdown(cx))
    }
}

pub(super) struct ClosedSocket;
impl Socket for ClosedSocket {
    fn try_read(&mut self, _: &mut dyn ReadBuf) -> io::Result<usize> {
        Err(DeadlineSocket::<Self>::broken())
    }
    fn try_write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(DeadlineSocket::<Self>::broken())
    }
    fn poll_read_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Err(DeadlineSocket::<Self>::broken()))
    }
    fn poll_write_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Err(DeadlineSocket::<Self>::broken()))
    }
    fn poll_shutdown(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
#[path = "deadline_test.rs"]
mod tests;
