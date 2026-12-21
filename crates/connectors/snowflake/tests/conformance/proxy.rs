//! An HTTPS proxy on `127.0.0.1` that the connector reaches Snowflake
//! through, so that the fixture can break its connections.
//!
//! gosnowflake verifies Snowflake's certificate against its host name, so a
//! proxy cannot stand in for the host. Instead the suite runs with
//! `HTTPS_PROXY` naming this proxy, which gosnowflake's HTTP transport
//! honours when no proxy option is set: each connection asks the proxy to
//! open a tunnel with `CONNECT`, and TLS runs end to end through it. The
//! downloads of result chunks from cloud storage use the same transport, so
//! they also go through the proxy and breaking connections interrupts them.
//!
//! gosnowflake retries a request whose connection failed, with the same
//! request ID, so Snowflake resumes it: a query keeps running and its read
//! ends normally once the driver reconnects. Breaking the connections
//! therefore also keeps the network down for [`OUTAGE`], longer than those
//! retries take, as a network failure that outlasts them would.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional},
    net::{TcpListener, TcpStream},
    runtime::Runtime,
    task::AbortHandle,
};

/// How long the network stays down after the connections break.
///
/// gosnowflake 2.4.0 sends a failed request again up to 7 times (its default
/// `MaxRetryCount`; the default `RequestTimeout` of 0 sets no time limit) and
/// sleeps between attempts for a decorrelated jitter backoff that starts at
/// 1 second and is capped at 16 seconds, so under 3 + 9 + 5 × 16 = 92 seconds
/// in all. Connections to the proxy fail at once during the outage.
const OUTAGE: Duration = Duration::from_secs(120);

/// The proxy, serving until its runtime stops.
pub struct Proxy {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    tunnels: Vec<AbortHandle>,
    /// Until when every new connection is closed at once.
    outage_until: Option<Instant>,
}

impl Proxy {
    /// Starts the proxy on `runtime` at `127.0.0.1:port`.
    pub fn start(runtime: &Runtime, port: u16) -> Self {
        let listener = runtime
            .block_on(TcpListener::bind(("127.0.0.1", port)))
            .expect("the proxy binds its port");
        let state = Arc::new(Mutex::new(State::default()));
        let accepting = Arc::clone(&state);
        runtime.spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let mut state = lock(&accepting);
                if state
                    .outage_until
                    .is_some_and(|until| Instant::now() < until)
                {
                    drop(client);
                    continue;
                }
                let tunnel = tokio::spawn(tunnel(client));
                state.tunnels.push(tunnel.abort_handle());
            }
        });
        Self { state }
    }

    /// Closes every open tunnel, as a network failure would, and closes
    /// every new connection at once for [`OUTAGE`], so that the driver's
    /// retries of a broken request fail too. A tunnel opened afterwards
    /// works.
    pub fn break_connections(&self) {
        let tunnels = {
            let mut state = lock(&self.state);
            state.outage_until = Some(Instant::now() + OUTAGE);
            std::mem::take(&mut state.tunnels)
        };
        for tunnel in tunnels {
            tunnel.abort();
        }
        // An aborted task closes its connections when the runtime drops it.
        std::thread::sleep(Duration::from_millis(50));
    }

    /// Returns once no outage that [`Proxy::break_connections`] started
    /// remains, so that the fixture's own requests can reach Snowflake.
    pub fn await_network(&self) {
        let until = lock(&self.state).outage_until;
        if let Some(wait) = until.and_then(|until| until.checked_duration_since(Instant::now())) {
            std::thread::sleep(wait);
        }
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Serves one `CONNECT host:port` request: opens the connection to the host
/// and copies bytes both ways until either side closes.
async fn tunnel(mut client: TcpStream) {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0_u8; 1];
        match client.read(&mut byte).await {
            Ok(1) => head.push(byte[0]),
            _ => return,
        }
    }
    let head = String::from_utf8_lossy(&head);
    let target = head
        .strip_prefix("CONNECT ")
        .and_then(|rest| rest.split_whitespace().next())
        .map(str::to_owned);
    let Some(target) = target else {
        let _ = client
            .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nconnection: close\r\n\r\n")
            .await;
        return;
    };
    let Ok(mut upstream) = TcpStream::connect(target).await else {
        let _ = client
            .write_all(b"HTTP/1.1 502 Bad Gateway\r\nconnection: close\r\n\r\n")
            .await;
        return;
    };
    if client
        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        .await
        .is_ok()
    {
        let _ = copy_bidirectional(&mut client, &mut upstream).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Sends `CONNECT` for `target` through the proxy at `port` and returns
    /// what the proxy answers before it closes or waits.
    async fn connect(port: u16, target: std::net::SocketAddr) -> String {
        let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        // During an outage the proxy may close before the request is written.
        let _ = client
            .write_all(format!("CONNECT {target} HTTP/1.1\r\n\r\n").as_bytes())
            .await;
        let mut answer = vec![0_u8; 64];
        let read = client.read(&mut answer).await.unwrap_or_default();
        String::from_utf8_lossy(&answer[..read]).into_owned()
    }

    #[test]
    fn breaking_the_connections_closes_new_ones_during_the_outage() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_io()
            .build()
            .unwrap();
        let port = std::net::TcpListener::bind(("127.0.0.1", 0))
            .and_then(|listener| listener.local_addr())
            .unwrap()
            .port();
        let proxy = Proxy::start(&runtime, port);
        let upstream = runtime
            .block_on(TcpListener::bind(("127.0.0.1", 0)))
            .unwrap();
        let target = upstream.local_addr().unwrap();

        let answer = runtime.block_on(connect(port, target));
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer:?}");

        proxy.break_connections();
        assert_eq!(runtime.block_on(connect(port, target)), "");
        assert!(lock(&proxy.state).tunnels.is_empty());
    }
}
