//! grpc-go selects an HTTPS proxy even for cleartext gRPC, then uses CONNECT.
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use std::{net::IpAddr, sync::OnceLock};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};
use tonic::transport::Uri;

struct Proxy(crate::go_uri::Uri);
fn authority(value: &str) -> (&str, Option<&str>) {
    if let Some(rest) = value.strip_prefix('[') {
        if let Some((host, rest)) = rest.split_once(']') {
            return (host, rest.strip_prefix(':'));
        }
    }
    if value.bytes().filter(|&b| b == b':').count() == 1 {
        let (host, port) = value.split_once(':').unwrap();
        (host, Some(port))
    } else {
        (value, None)
    }
}
fn ip(value: &str) -> Option<IpAddr> {
    let value = value.split_once('%').map_or(value, |(host, _)| host);
    value.parse::<IpAddr>().ok().map(|value| match value {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(value, IpAddr::V4),
        _ => value,
    })
}
fn network(rule: &str, address: IpAddr) -> Option<bool> {
    let (host, bits) = rule.split_once('/')?;
    let bits: u32 = bits.parse().ok()?;
    match (host.parse::<IpAddr>().ok()?, address) {
        (IpAddr::V4(net), IpAddr::V4(addr)) if bits <= 32 => {
            let mask = u32::MAX.checked_shl(32 - bits).unwrap_or(0);
            Some(u32::from(net) & mask == u32::from(addr) & mask)
        }
        (IpAddr::V6(net), IpAddr::V6(addr)) if bits <= 128 => {
            let mask = u128::MAX.checked_shl(128 - bits).unwrap_or(0);
            Some(u128::from(net) & mask == u128::from(addr) & mask)
        }
        (IpAddr::V6(net), IpAddr::V4(addr))
            if (96..=128).contains(&bits) && net.to_ipv4_mapped().is_some() =>
        {
            let mask = u32::MAX.checked_shl(128 - bits).unwrap_or(0);
            Some(u32::from(net.to_ipv4_mapped().unwrap()) & mask == u32::from(addr) & mask)
        }
        (IpAddr::V4(_), _) if bits <= 32 => Some(false),
        (IpAddr::V6(_), _) if bits <= 128 => Some(false),
        _ => None,
    }
}
fn bypass(authority_value: &str, rules: &str) -> bool {
    let (host, port) = authority(authority_value);
    let address = ip(host);
    if host == "localhost" || address.is_some_and(|ip| ip.is_loopback()) {
        return true;
    }
    let host = host.to_lowercase();
    let port = port.unwrap_or("443");
    for rule in rules
        .split(',')
        .map(str::trim)
        .map(str::to_lowercase)
        .filter(|s| !s.is_empty())
    {
        if rule == "*" {
            return true;
        }
        if let Some(address) = address {
            if let Some(matches) = network(&rule, address) {
                if matches {
                    return true;
                }
                continue;
            }
        }
        let (name, restricted) = authority(&rule);
        if name.is_empty() || restricted.is_some_and(|p| !p.is_empty() && p != port) {
            continue;
        }
        if let Some(rule_ip) = ip(name) {
            if address == Some(rule_ip) {
                return true;
            }
            continue;
        }
        if address.is_some() {
            continue;
        }
        let name = name
            .strip_prefix("*.")
            .map(|s| format!(".{s}"))
            .unwrap_or_else(|| name.to_owned());
        let subdomains_only = name.starts_with('.');
        let name = name.trim_start_matches('.');
        let ascii = if name.is_ascii() {
            name.to_owned()
        } else {
            reqwest::Url::parse(&format!("http://{name}"))
                .ok()
                .and_then(|url| url.host_str().map(str::to_owned))
                .unwrap_or_else(|| name.to_owned())
        };
        if host.ends_with(&format!(".{ascii}")) || !subdomains_only && host == ascii {
            return true;
        }
    }
    false
}
fn select(proxy: &str, no_proxy: &str, target: &str) -> Option<Proxy> {
    if proxy.is_empty() {
        return None;
    }
    let parsed = crate::go_uri::Uri::parse(proxy);
    let parsed = match parsed {
        Ok(parsed) if !parsed.scheme.is_empty() && !parsed.host.is_empty() => parsed,
        _ => crate::go_uri::Uri::parse(&format!("http://{proxy}")).ok()?,
    };
    (!bypass(target, no_proxy)).then_some(Proxy(parsed))
}
fn environment(upper: &str, lower: &str) -> String {
    [upper, lower]
        .into_iter()
        .filter_map(|key| std::env::var(key).ok())
        .find(|v| !v.is_empty())
        .unwrap_or_default()
}
impl Proxy {
    fn auth(&self) -> Option<String> {
        self.0.user.as_ref().map(|user| {
            let mut bytes = user.username.clone();
            bytes.push(b':');
            bytes.extend(user.password.as_deref().unwrap_or_default());
            format!("Basic {}", STANDARD.encode(bytes))
        })
    }
}
async fn dial(
    target: &str,
    default_port: u16,
    proxy: Option<Proxy>,
) -> Result<BufReader<TcpStream>> {
    let (host, port) = authority(target);
    let port = port
        .filter(|p| !p.is_empty())
        .map(str::parse::<u16>)
        .transpose()?
        .unwrap_or(default_port);
    let (socket, proxy) = if let Some(proxy) = proxy {
        let raw = std::str::from_utf8(&proxy.0.host).context("invalid gRPC proxy host")?;
        let (proxy_host, proxy_port) = authority(raw);
        ensure!(!proxy_host.is_empty(), "missing gRPC proxy host");
        // grpc-go's DNS resolver defaults proxy endpoints to443 independently
        // of the proxy URL's scheme; the tunnel handshake itself is HTTP.
        let proxy_port = proxy_port
            .filter(|p| !p.is_empty())
            .map(str::parse::<u16>)
            .transpose()?
            .unwrap_or(443);
        (
            TcpStream::connect((proxy_host, proxy_port)).await?,
            Some(proxy),
        )
    } else {
        (TcpStream::connect((host, port)).await?, None)
    };
    socket.set_nodelay(true)?;
    let mut stream = BufReader::new(socket);
    if let Some(proxy) = proxy {
        let backend = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let mut request =
            format!("CONNECT {backend} HTTP/1.1\r\nHost: {backend}\r\nUser-Agent: ticdc-rs\r\n");
        if let Some(auth) = proxy.auth() {
            request.push_str(&format!("Proxy-Authorization: {auth}\r\n"));
        }
        request.push_str("\r\n");
        stream.write_all(request.as_bytes()).await?;
        stream.flush().await?;
        // Take bounds even a single unterminated header. BufReader retains any
        // tunnel bytes coalesced with the HTTP response for TLS/HTTP2 to read.
        let mut bounded = (&mut stream).take(32 * 1024);
        let mut line = Vec::new();
        ensure!(
            bounded.read_until(b'\n', &mut line).await? > 0,
            "missing HTTP CONNECT response"
        );
        let status = std::str::from_utf8(&line).context("invalid HTTP CONNECT status")?;
        let words = status.split_whitespace().collect::<Vec<_>>();
        ensure!(
            words.len() >= 2 && matches!(words[0], "HTTP/1.0" | "HTTP/1.1"),
            "invalid HTTP CONNECT status"
        );
        ensure!(
            words[1] == "200",
            "HTTP CONNECT rejected with status {}",
            words[1]
        );
        loop {
            line.clear();
            let n = bounded.read_until(b'\n', &mut line).await?;
            ensure!(n > 0, "incomplete or oversized HTTP CONNECT headers");
            if line == b"\r\n" || line == b"\n" {
                break;
            }
        }
    }
    Ok(stream)
}
pub(crate) async fn connect(uri: &Uri, secure: bool) -> Result<BufReader<TcpStream>> {
    static ENV: OnceLock<(String, String)> = OnceLock::new();
    let (proxy, no_proxy) = ENV.get_or_init(|| {
        (
            environment("HTTPS_PROXY", "https_proxy"),
            environment("NO_PROXY", "no_proxy"),
        )
    });
    let target = uri
        .authority()
        .context("missing gRPC endpoint host")?
        .as_str();
    dial(
        target,
        if secure { 443 } else { 80 },
        select(proxy, no_proxy, target),
    )
    .await
}

#[cfg(test)]
#[path = "proxy/tests.rs"]
mod tests;
