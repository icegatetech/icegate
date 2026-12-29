//! OTLP gRPC server implementation.

use icegate_common::{
    ApplicationProtocol, ListenerRuntime, MemoryPressure, MemoryShedInterceptor, ServerListener,
    TenantPolicyInterceptor, TenantResolver,
};
use opentelemetry_proto::tonic::collector::{
    logs::v1::logs_service_server::LogsServiceServer, metrics::v1::metrics_service_server::MetricsServiceServer,
    trace::v1::trace_service_server::TraceServiceServer,
};
use tonic::{codec::CompressionEncoding, service::interceptor::InterceptedService, transport::Server};

use super::{
    OtlpGrpcConfig,
    services::{OtlpGrpcService, PROTOCOL_GRPC, SIGNAL_LOGS, SIGNAL_METRICS, SIGNAL_TRACES},
    tenant::OtlpTenantRejectionRecorder,
};

/// Run the OTLP gRPC server.
///
/// Starts a tonic gRPC server that handles `OpenTelemetry` Protocol requests
/// for logs, traces, and metrics ingestion. Request bodies may be uncompressed or compressed
/// with gzip or zstd; responses are sent uncompressed.
///
/// Binds `config.host:config.port` and serves over TLS, offering ALPN `h2`, when `runtime`
/// carries a certificate, and plaintext otherwise. Returns once the runtime's token is
/// cancelled and the server has drained.
///
/// # Errors
///
/// Returns an error if:
/// - The server fails to bind to the address
/// - The server encounters a fatal error during operation
pub async fn run(
    service: OtlpGrpcService,
    config: OtlpGrpcConfig,
    runtime: ListenerRuntime,
    memory_pressure: MemoryPressure,
    tenant_resolver: TenantResolver,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = ServerListener::bind(&config.host, config.port, ApplicationProtocol::Grpc, &runtime).await?;
    let cancel_token = runtime.cancel_token().clone();
    let metrics = service.metrics();

    // Reject before protobuf decode / session build while under memory pressure. Wrapping
    // the *configured* server with `InterceptedService::new` (uniform with Flight SQL)
    // preserves `NamedService` routing and any future `max_*_message_size` limits, which
    // `with_interceptor` would silently reset to tonic's 4 MiB default.
    let shed = MemoryShedInterceptor::new(memory_pressure, "otlp_grpc");

    // One tenant interceptor per server: the signal it labels its rejections with
    // is the service's own, known statically, so no request path is parsed.
    let make_tenant_interceptor = |signal| {
        TenantPolicyInterceptor::new(
            tenant_resolver.clone(),
            OtlpTenantRejectionRecorder::new(metrics.clone(), signal),
            PROTOCOL_GRPC,
        )
    };

    tracing::info!("Starting OTLP gRPC server on {}", listener.local_addr());

    // Nested wrapping, shed outermost: the outer interceptor runs first, and
    // shedding under memory pressure must precede reading the tenant headers.
    // `NamedService` passes through both layers, so routing is unaffected.
    Server::builder()
        .add_service(InterceptedService::new(
            InterceptedService::new(
                LogsServiceServer::new(service.clone())
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd),
                make_tenant_interceptor(SIGNAL_LOGS),
            ),
            shed.clone(),
        ))
        .add_service(InterceptedService::new(
            InterceptedService::new(
                TraceServiceServer::new(service.clone())
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd),
                make_tenant_interceptor(SIGNAL_TRACES),
            ),
            shed.clone(),
        ))
        .add_service(InterceptedService::new(
            InterceptedService::new(
                MetricsServiceServer::new(service)
                    .accept_compressed(CompressionEncoding::Gzip)
                    .accept_compressed(CompressionEncoding::Zstd),
                make_tenant_interceptor(SIGNAL_METRICS),
            ),
            shed,
        ))
        .serve_with_incoming_shutdown(listener.into_incoming(), async move {
            cancel_token.cancelled().await;
            tracing::info!("OTLP gRPC server shutting down gracefully");
        })
        .await?;

    tracing::info!("OTLP gRPC server stopped");

    Ok(())
}
