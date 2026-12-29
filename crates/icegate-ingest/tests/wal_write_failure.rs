//! A WAL write that fails reaches the OTLP client as a retryable error, over a real socket into
//! the router or the gRPC service.
//!
//! A partial success would tell the client not to retry, and the records of the failed write
//! would be lost. The write channel is served by a writer that fails every write, the way the WAL
//! writer answers when it gives up on a segment.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::net::Ipv4Addr;

use icegate_common::{ListenerRuntime, MemoryPressure, TenantId, TenantResolver};
use icegate_ingest::{
    infra::metrics::OtlpMetrics,
    otlp_grpc::{self, OtlpGrpcConfig, OtlpGrpcService},
    otlp_http::{self, OtlpHttpConfig, OtlpHttpState},
};
use icegate_queue::{WriteChannel, WriteResult};
use opentelemetry_proto::tonic::{
    collector::logs::v1::{ExportLogsServiceRequest, logs_service_client::LogsServiceClient},
    common::v1::{AnyValue, any_value::Value},
    logs::v1::{LogRecord, ResourceLogs, ScopeLogs},
};
use prost::Message as _;
use support::{RunningServer, build_grpc_endpoint, read_status_code, reserve_port};
use tokio::{io::AsyncWriteExt as _, net::TcpStream, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tonic::Code;

const TENANT: &str = "tenant-a";

/// A write channel whose every write is answered as failed, and the task answering it.
fn spawn_failing_writer() -> (WriteChannel, JoinHandle<()>) {
    let (write_channel, mut write_receiver) = icegate_queue::channel(1);
    let writer = tokio::spawn(async move {
        while let Some(request) = write_receiver.recv().await {
            // The handler may have given up on the request already; nothing is lost then.
            let _ = request
                .response_tx
                .send(WriteResult::failed("max retries exceeded on conflict", None));
        }
    });
    (write_channel, writer)
}

fn single_tenant() -> TenantResolver {
    TenantResolver::Single(TenantId::new(TENANT).expect("a valid tenant id"))
}

/// One log record, so the request reaches the WAL write.
fn one_log_request() -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    time_unix_nano: 1_700_000_000_000_000_000,
                    body: Some(AnyValue {
                        value: Some(Value::StringValue("written to a failing WAL".to_string())),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

#[tokio::test]
async fn otlp_grpc_answers_unavailable_when_the_wal_write_fails() {
    let (write_channel, writer) = spawn_failing_writer();
    let cancel_token = CancellationToken::new();
    let port = reserve_port();
    let service = OtlpGrpcService::new(write_channel, 4, true, OtlpMetrics::new_disabled());
    let config = OtlpGrpcConfig {
        host: Ipv4Addr::LOCALHOST.to_string(),
        port,
        ..OtlpGrpcConfig::default()
    };
    let server = otlp_grpc::run(
        service,
        config,
        ListenerRuntime::new(cancel_token.clone(), None),
        MemoryPressure::inert(),
        single_tenant(),
    );
    let server = RunningServer::start(port, cancel_token, server).await;

    let channel = build_grpc_endpoint("http", server.port)
        .connect()
        .await
        .expect("connect in plaintext");
    let status = LogsServiceClient::new(channel)
        .export(one_log_request())
        .await
        .expect_err("a failed WAL write fails the export");
    server.stop().await;
    writer.abort();

    assert_eq!(status.code(), Code::Unavailable, "got {status:?}");
}

#[tokio::test]
async fn otlp_http_answers_503_when_the_wal_write_fails() {
    let (write_channel, writer) = spawn_failing_writer();
    let cancel_token = CancellationToken::new();
    let port = reserve_port();
    let state = OtlpHttpState {
        write_channel,
        wal_row_group_size: 4,
        operations_enabled: true,
        metrics: OtlpMetrics::new_disabled(),
    };
    let config = OtlpHttpConfig {
        host: Ipv4Addr::LOCALHOST.to_string(),
        port,
        ..OtlpHttpConfig::default()
    };
    let server = otlp_http::run(
        state,
        config,
        ListenerRuntime::new(cancel_token.clone(), None),
        MemoryPressure::inert(),
        single_tenant(),
    );
    let server = RunningServer::start(port, cancel_token, server).await;

    let body = one_log_request().encode_to_vec();
    let head = format!(
        "POST /v1/logs HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/x-protobuf\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, server.port)).await.expect("connect");
    stream.write_all(head.as_bytes()).await.expect("send the head");
    stream.write_all(&body).await.expect("send the body");
    let status = read_status_code(&mut stream).await;
    drop(stream);
    server.stop().await;
    writer.abort();

    assert_eq!(status, 503);
}
