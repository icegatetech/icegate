//! Listener helpers shared by the tests that cross a real socket into the OTLP servers.

use std::{error::Error, future::Future, net::Ipv4Addr, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncReadExt as _},
    net::TcpStream,
    task::JoinHandle,
};
use tokio_util::sync::{CancellationToken, DropGuard};
use tonic::transport::Endpoint;

/// The upper bound of every wait, so a hang fails the test instead of the run.
pub const STEP_TIMEOUT: Duration = Duration::from_secs(10);

pub type ServerOutcome = Result<(), Box<dyn Error + Send + Sync>>;

/// A port nothing is listening on. Another process may take it before the server binds, which
/// the readiness wait reports as a server that exited.
pub fn reserve_port() -> u16 {
    std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .expect("bind a free port")
        .local_addr()
        .expect("local address")
        .port()
}

/// An ingest server task running on [`Self::port`].
pub struct RunningServer {
    pub port: u16,
    cancel_token: CancellationToken,
    handle: JoinHandle<ServerOutcome>,
    /// Cancels the server when the test ends, including by panic.
    _cancel_on_drop: DropGuard,
}

impl RunningServer {
    /// Spawn `server` and return once its port accepts connections.
    pub async fn start(
        port: u16,
        cancel_token: CancellationToken,
        server: impl Future<Output = ServerOutcome> + Send + 'static,
    ) -> Self {
        let mut handle = tokio::spawn(server);
        let started = tokio::time::timeout(STEP_TIMEOUT, async {
            loop {
                if handle.is_finished() {
                    // Carries the server's own error, usually a failed bind.
                    let outcome = (&mut handle).await;
                    panic!("the server exited before it accepted a connection: {outcome:?}");
                }
                if TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await.is_ok() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        started.expect("the server accepts connections in time");

        Self {
            port,
            _cancel_on_drop: cancel_token.clone().drop_guard(),
            cancel_token,
            handle,
        }
    }

    /// Cancel the server and require it to stop cleanly, as the binary's shutdown does.
    pub async fn stop(self) {
        self.cancel_token.cancel();
        tokio::time::timeout(STEP_TIMEOUT, self.handle)
            .await
            .expect("the server stops in time after cancellation")
            .expect("the server task does not panic")
            .expect("the server stops without an error");
    }
}

/// Read an HTTP/1.1 answer from `stream` up to its status line and return the status code.
pub async fn read_status_code(stream: &mut (impl AsyncRead + Unpin)) -> u16 {
    let mut response = Vec::new();
    let mut chunk = [0_u8; 256];
    let status_line_end = loop {
        if let Some(position) = response.windows(2).position(|pair| pair == b"\r\n") {
            break position;
        }
        let read = tokio::time::timeout(STEP_TIMEOUT, stream.read(&mut chunk))
            .await
            .expect("the answer arrives in time")
            .expect("read the answer");
        assert_ne!(read, 0, "the connection closed before a status line arrived");
        response.extend_from_slice(&chunk[..read]);
    };

    // "HTTP/1.1 400 Bad Request": the code is the second field.
    let status_line = std::str::from_utf8(&response[..status_line_end]).expect("an ASCII status line");
    status_line
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("a numeric status code")
}

pub fn build_grpc_endpoint(scheme: &str, port: u16) -> Endpoint {
    Endpoint::from_shared(format!("{scheme}://{}:{port}", Ipv4Addr::LOCALHOST))
        .expect("endpoint")
        .connect_timeout(STEP_TIMEOUT)
        .timeout(STEP_TIMEOUT)
}
