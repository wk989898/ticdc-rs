//! Each Kerberos exchange runs in a child with its own krb5 configuration.
//! Passwords, credentials and tokens cross an inherited socket, never argv.
use super::{Bytes, Gssapi};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

const LIMIT: usize = 4 * 1024 * 1024;
const WORKER: &str = "--internal-kafka-gssapi-worker-v1";
#[cfg(target_os = "linux")]
mod backend;

pub(crate) fn validate(_options: &Gssapi) -> Result<()> {
    ensure!(
        cfg!(target_os = "linux"),
        "[CDC:ErrRustUnsupportedFeature]Kafka GSSAPI requires the Linux isolated worker"
    );
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum Request {
    Start { options: Gssapi, broker: String },
    Challenge { token: Bytes },
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum Reply {
    Token { token: Bytes, finished: bool },
    Error { message: String },
}

pub(crate) fn worker_requested() -> bool {
    std::env::args().skip(1).eq([WORKER])
}

#[cfg(target_os = "linux")]
pub(crate) fn worker_main() -> Result<()> {
    use std::{
        io::{Read, Write},
        os::fd::{AsRawFd, FromRawFd, OwnedFd},
    };
    // Duplicate and validate the inherited descriptor before taking ownership.
    // A direct invocation of the private command may have no IPC socket at all.
    let fd = unsafe { libc::fcntl(3, libc::F_DUPFD_CLOEXEC, 4) };
    ensure!(fd >= 0, "missing inherited Kerberos worker socket");
    let descriptor = unsafe { OwnedFd::from_raw_fd(fd) };
    let mut kind: libc::c_int = 0;
    let mut length = std::mem::size_of_val(&kind) as libc::socklen_t;
    let status = unsafe {
        libc::getsockopt(
            descriptor.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_TYPE,
            (&mut kind as *mut libc::c_int).cast(),
            &mut length,
        )
    };
    ensure!(
        status == 0 && kind == libc::SOCK_STREAM,
        "Kerberos worker requires a stream socket"
    );
    let mut address: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let mut length = std::mem::size_of_val(&address) as libc::socklen_t;
    let status = unsafe {
        libc::getsockname(
            descriptor.as_raw_fd(),
            (&mut address as *mut libc::sockaddr_storage).cast(),
            &mut length,
        )
    };
    ensure!(
        status == 0 && address.ss_family == libc::AF_UNIX as libc::sa_family_t,
        "Kerberos worker requires a Unix stream socket"
    );
    let mut channel = std::os::unix::net::UnixStream::from(descriptor);
    fn read(channel: &mut impl Read) -> Result<Request> {
        let mut length = [0; 4];
        channel.read_exact(&mut length)?;
        let length = u32::from_be_bytes(length) as usize;
        ensure!(
            length > 0 && length <= LIMIT,
            "invalid Kerberos worker request length"
        );
        let mut body = vec![0; length];
        channel.read_exact(&mut body)?;
        Ok(serde_json::from_slice(&body)?)
    }
    fn write(channel: &mut impl Write, reply: Reply) -> Result<()> {
        let body = serde_json::to_vec(&reply)?;
        ensure!(body.len() <= LIMIT, "Kerberos worker response too large");
        channel.write_all(&u32::try_from(body.len())?.to_be_bytes())?;
        channel.write_all(&body)?;
        Ok(())
    }
    let mut exchange = || -> Result<()> {
        let Request::Start { options, broker } = read(&mut channel)? else {
            anyhow::bail!("Kerberos worker expected an initial request");
        };
        validate(&options)?;
        let (mut session, initial) = backend::Session::new(&options, &broker)?;
        write(
            &mut channel,
            Reply::Token {
                token: Bytes(initial),
                finished: false,
            },
        )?;
        let Request::Challenge { token } = read(&mut channel)? else {
            anyhow::bail!("Kerberos worker expected a challenge");
        };
        let response = session.finish(&token.0)?;
        write(
            &mut channel,
            Reply::Token {
                token: Bytes(response),
                finished: true,
            },
        )?;
        Ok(())
    };
    let result = exchange();
    if let Err(error) = &result {
        write(
            &mut channel,
            Reply::Error {
                message: format!("{error:#}"),
            },
        )?;
    }
    result
}
#[cfg(not(target_os = "linux"))]
pub(crate) fn worker_main() -> Result<()> {
    anyhow::bail!("[CDC:ErrRustUnsupportedFeature]Kafka GSSAPI requires Linux");
}

#[cfg(target_os = "linux")]
pub(crate) struct Worker {
    child: Option<tokio::process::Child>,
    channel: tokio::net::UnixStream,
}
#[cfg(target_os = "linux")]
impl Worker {
    fn spawn(options: Option<&Gssapi>) -> Result<Self> {
        use std::{
            os::{fd::AsRawFd, unix::ffi::OsStringExt},
            process::Stdio,
        };
        let (parent, socket) = std::os::unix::net::UnixStream::pair()?;
        parent.set_nonblocking(true)?;
        let fd = socket.as_raw_fd();
        let expected_parent = std::process::id();
        let mut command = tokio::process::Command::new(std::env::current_exe()?);
        #[cfg(not(test))]
        command.arg(WORKER);
        #[cfg(test)]
        command
            .args([
                "--exact",
                "kafka::sasl::gssapi::tests::worker_entry_rejects_malformed_requests",
                "--nocapture",
            ])
            .env("TICDC_GSSAPI_TEST_WORKER", "fd3-v1");
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        command
            .env_remove("KRB5_TRACE")
            .env_remove("KRB5_CLIENT_KTNAME")
            .env_remove("KRB5_KTNAME");
        command.env(
            "KRB5CCNAME",
            format!("MEMORY:ticdc-{}", uuid::Uuid::new_v4()),
        );
        if let Some(options) = options {
            command.env(
                "KRB5_CONFIG",
                std::ffi::OsString::from_vec(options.config.0.clone()),
            );
        }
        // Only async-signal-safe syscalls run between fork and exec.
        unsafe {
            command.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::getppid() != expected_parent as libc::pid_t {
                    return Err(std::io::Error::from_raw_os_error(libc::ECHILD));
                }
                if fd != 3 && libc::dup2(fd, 3) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::fcntl(3, libc::F_SETFD, 0) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().context("start isolated Kerberos worker")?;
        drop(socket);
        Ok(Self {
            child: Some(child),
            channel: tokio::net::UnixStream::from_std(parent)?,
        })
    }
    async fn send(&mut self, request: Request) -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let body = serde_json::to_vec(&request)?;
        ensure!(body.len() <= LIMIT, "Kerberos worker request too large");
        self.channel.write_u32(u32::try_from(body.len())?).await?;
        self.channel.write_all(&body).await?;
        Ok(())
    }
    async fn token(&mut self, expected_finished: bool) -> Result<Vec<u8>> {
        use tokio::io::AsyncReadExt;
        let length = self.channel.read_u32().await? as usize;
        ensure!(
            length > 0 && length <= LIMIT,
            "invalid Kerberos worker response length"
        );
        let mut body = vec![0; length];
        self.channel.read_exact(&mut body).await?;
        match serde_json::from_slice::<Reply>(&body)? {
            Reply::Token { token, finished } => {
                ensure!(
                    finished == expected_finished,
                    "unexpected Kerberos worker state"
                );
                Ok(token.0)
            }
            Reply::Error { message } => Err(anyhow::anyhow!(message)),
        }
    }
    pub(crate) async fn open(options: &Gssapi, broker: &str) -> Result<(Self, Vec<u8>)> {
        validate(options)?;
        let mut worker = Self::spawn(Some(options))?;
        worker
            .send(Request::Start {
                options: options.clone(),
                broker: broker.into(),
            })
            .await?;
        let token = worker.token(false).await?;
        Ok((worker, token))
    }
    pub(crate) async fn finish(mut self, token: Vec<u8>) -> Result<Vec<u8>> {
        self.send(Request::Challenge {
            token: Bytes(token),
        })
        .await?;
        let response = self.token(true).await?;
        let status = self
            .child
            .as_mut()
            .context("missing Kerberos worker")?
            .wait()
            .await?;
        self.child.take();
        ensure!(status.success(), "Kerberos worker failed after exchange");
        Ok(response)
    }
}
#[cfg(target_os = "linux")]
impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    let _ = child.wait().await;
                });
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "gssapi/tests.rs"]
mod tests;
