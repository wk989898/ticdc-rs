use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct Probe {
    readable: bool,
    writes: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}
impl Drop for Probe {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
impl Socket for Probe {
    fn try_read(&mut self, buf: &mut dyn ReadBuf) -> io::Result<usize> {
        if !self.readable {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        buf.put_slice(b"x");
        Ok(1)
    }
    fn try_write(&mut self, _: &[u8]) -> io::Result<usize> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Ok(1)
    }
    fn poll_read_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Pending
    }
    fn poll_write_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Pending
    }
    fn poll_shutdown(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn probe(readable: bool) -> DeadlineSocket<Probe> {
    DeadlineSocket::new(
        Probe {
            readable,
            writes: Arc::default(),
            dropped: Arc::default(),
        },
        Some(Duration::from_secs(60)),
        Arc::new(Mutex::new(Idle::new(Some(Duration::from_secs(60))))),
    )
}

#[test]
fn partial_reads_reset_idle_deadline_and_stalled_read_drops_transport() {
    let mut socket = probe(true);
    let dropped = socket.socket.as_ref().unwrap().dropped.clone();
    let mut buf = bytes::BytesMut::with_capacity(8);
    assert_eq!(socket.try_read(&mut buf).unwrap(), 1);
    assert!(socket.read.at.is_none());
    socket.socket.as_mut().unwrap().readable = false;
    assert_eq!(
        socket.try_read(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(socket.read.at.is_some());
    socket.read.at = Some(Instant::now() - Duration::from_secs(1));
    let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(
        matches!(socket.poll_read_ready(&mut cx), Poll::Ready(Err(e)) if e.kind() == io::ErrorKind::TimedOut)
    );
    assert!(dropped.load(Ordering::SeqCst));
    assert!(socket.try_read(&mut buf).is_err());
    assert!(socket.socket.is_none());
}

#[test]
fn partial_writes_share_one_deadline_and_timeout_drops_transport() {
    let mut socket = probe(false);
    let raw = socket.socket.as_ref().unwrap();
    let (writes, dropped) = (raw.writes.clone(), raw.dropped.clone());
    assert_eq!(socket.try_write(b"abc").unwrap(), 1);
    let at = socket.write.lock().unwrap().at.unwrap();
    assert_eq!(socket.try_write(b"bc").unwrap(), 1);
    assert_eq!(socket.write.lock().unwrap().at, Some(at));
    socket.write.lock().unwrap().at = Some(Instant::now() - Duration::from_secs(1));
    assert_eq!(
        socket.try_write(b"c").unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(writes.load(Ordering::SeqCst), 2);
    assert!(dropped.load(Ordering::SeqCst));
}

#[test]
fn expired_execution_context_never_polls_the_operation() {
    let polled = AtomicBool::new(false);
    let operation = std::future::poll_fn(|_| {
        polled.store(true, Ordering::SeqCst);
        Poll::Ready(())
    });
    let mut future = std::pin::pin!(limit(
        Some(Instant::now() - Duration::from_secs(1)),
        operation
    ));
    let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(
        matches!(future.as_mut().poll(&mut cx), Poll::Ready(Err(e)) if e.get_ref().is_some_and(|e|e.is::<ExecutionTimeout>()))
    );
    assert!(!polled.load(Ordering::SeqCst));
}

#[test]
fn physical_mysql_frames_each_get_a_fresh_write_interval_including_empty_tail() {
    struct Frames {
        clock: WriteClock,
        observed: Arc<Mutex<Vec<(u8, usize)>>>,
    }
    impl Socket for Frames {
        fn try_read(&mut self, _: &mut dyn ReadBuf) -> io::Result<usize> {
            Err(io::ErrorKind::WouldBlock.into())
        }
        fn try_write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut clock = self.clock.lock().unwrap();
            // The previous completed packet deliberately exhausted its clock.
            assert!(clock.at.is_none(), "physical packet reused a deadline");
            let length = usize::from(buf[0]) | usize::from(buf[1]) << 8 | usize::from(buf[2]) << 16;
            assert_eq!(buf.len(), length + 4);
            self.observed.lock().unwrap().push((buf[3], length));
            clock.at = Some(Instant::now() - Duration::from_secs(1));
            Ok(buf.len())
        }
        fn poll_read_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
        fn poll_write_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }
    const MAX: usize = 0xff_ffff;
    for length in [MAX - 1, MAX, MAX + 7] {
        let clock = Arc::new(Mutex::new(Idle::new(Some(Duration::from_secs(60)))));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let charset = crate::collation::CharSet::utf8mb4;
        let mut stream = crate::connection::MySqlStream::with_socket(
            charset,
            charset.default_collation(),
            &crate::MySqlConnectOptions::new(),
            Frames {
                clock: clock.clone(),
                observed: observed.clone(),
            },
            clock,
        );
        stream
            .write_packet(crate::protocol::text::Query(&"x".repeat(length - 1)))
            .unwrap();
        let mut flush = std::pin::pin!(stream.flush());
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        assert!(matches!(flush.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        let expected = if length < MAX {
            vec![(0, length)]
        } else {
            vec![(0, MAX), (1, length - MAX)]
        };
        assert_eq!(*observed.lock().unwrap(), expected);
    }
}
