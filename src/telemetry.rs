//! Logging and tracing setup.

use std::time::Duration;

use axum::{
    extract::MatchedPath,
    http::{Request, Response},
};
use tower_http::trace::{HttpMakeClassifier, TraceLayer};
use tracing::{Span, field::Empty};
use tracing_subscriber::{
    EnvFilter, Layer as _, Registry, layer::SubscriberExt as _, util::SubscriberInitExt as _,
};

#[cfg(feature = "otel")]
use opentelemetry::trace::TracerProvider as _;
#[cfg(feature = "otel")]
use opentelemetry_otlp::WithExportConfig as _;

/// The exporters `init` started. Hold it until `shutdown`.
#[derive(Debug)]
#[allow(missing_copy_implementations)] // empty without `otel`
pub struct State {
    #[cfg(feature = "otel")]
    otel: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
}

/// The layer `trace_layer` returns.
pub type Trace = TraceLayer<HttpMakeClassifier, MakeSpan, (), OnResponse, (), (), ()>;

/// Opens a span per request and logs its end. Add it with `Router::layer`, so the span sees the
/// matched route.
#[must_use]
pub fn trace_layer() -> Trace {
    TraceLayer::new_for_http()
        .make_span_with(MakeSpan)
        .on_request(())
        .on_response(OnResponse)
        .on_body_chunk(())
        .on_eos(())
        .on_failure(())
}

/// Probes and scrapes hit these constantly; they get no span.
fn is_quiet(path: &str) -> bool {
    matches!(path, "/ready" | "/metrics")
}

#[derive(Debug, Clone, Copy)]
pub struct MakeSpan;

impl<B> tower_http::trace::MakeSpan<B> for MakeSpan {
    fn make_span(&mut self, request: &Request<B>) -> Span {
        if is_quiet(request.uri().path()) {
            return Span::none();
        }
        let route = request
            .extensions()
            .get::<MatchedPath>()
            .map(MatchedPath::as_str);
        let span = tracing::info_span!(
            "request",
            method = %request.method(),
            route,
            status = Empty,
            latency_ms = Empty,
            otel.name = Empty,
            otel.kind = Empty,
            trace_id = Empty,
        );
        #[cfg(feature = "otel")]
        set_otel_parent(request, route, &span);
        span
    }
}

#[derive(Debug, Clone, Copy)]
pub struct OnResponse;

impl<B> tower_http::trace::OnResponse<B> for OnResponse {
    fn on_response(self, response: &Response<B>, latency: Duration, span: &Span) {
        if span.is_none() {
            return;
        }
        let status = response.status();
        span.record("status", status.as_u16());
        span.record("latency_ms", latency.as_millis());
        if status.is_server_error() {
            tracing::warn!(parent: span, "request failed");
        } else {
            tracing::debug!(parent: span, "finished");
        }
    }
}

/// Continues the trace named in the request's `traceparent` header (Grafana sends one when its
/// own tracing is on). Without one, the span starts a new trace. Records the trace id either
/// way, so log lines can be matched to it.
#[cfg(feature = "otel")]
fn set_otel_parent<B>(request: &Request<B>, route: Option<&str>, span: &Span) {
    use opentelemetry::trace::TraceContextExt as _;
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;

    struct Headers<'a>(&'a axum::http::HeaderMap);
    impl opentelemetry::propagation::Extractor for Headers<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key).and_then(|v| v.to_str().ok())
        }
        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(axum::http::HeaderName::as_str).collect()
        }
    }

    let parent =
        opentelemetry::global::get_text_map_propagator(|p| p.extract(&Headers(request.headers())));
    let _ = span.set_parent(parent);
    // Name and kind must be set before `context()` starts the span.
    span.record(
        "otel.name",
        format!("{} {}", request.method(), route.unwrap_or("unmatched")),
    );
    span.record("otel.kind", "server");
    let trace_id = span.context().span().span_context().trace_id();
    span.record("trace_id", tracing::field::display(trace_id));
}

/// Records every request. The default sampler follows the parent's sampled flag, so an unsampled
/// `traceparent` from Grafana would drop our spans too.
#[cfg(feature = "otel")]
fn provider_builder() -> opentelemetry_sdk::trace::TracerProviderBuilder {
    opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_sampler(opentelemetry_sdk::trace::Sampler::AlwaysOn)
}

#[cfg(feature = "otel")]
fn init_otel(
    endpoint: &str,
    app_name: &'static str,
) -> Result<opentelemetry_sdk::trace::SdkTracerProvider, Box<dyn std::error::Error>> {
    opentelemetry::global::set_text_map_propagator(
        opentelemetry_sdk::propagation::TraceContextPropagator::new(),
    );
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()?;
    Ok(provider_builder()
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(app_name)
                .build(),
        )
        .with_batch_exporter(exporter)
        .build())
}

/// Logs to stdout, filtered by `RUST_LOG` (default `info`), plus OTLP when `otel_endpoint` is
/// given and the `otel` feature is on.
pub fn init(
    otel_endpoint: Option<&str>,
    app_name: &'static str,
) -> Result<State, Box<dyn std::error::Error>> {
    let log_env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let core_env_filter = EnvFilter::new(concat!(env!("CARGO_CRATE_NAME"), "=trace,info"));
    let fmt_layer = tracing_subscriber::fmt::layer()
        .compact()
        .with_filter(log_env_filter);
    let subscriber = Registry::default().with(core_env_filter).with(fmt_layer);

    #[cfg(feature = "otel")]
    let otel = otel_endpoint
        .map(|endpoint| init_otel(endpoint, app_name))
        .transpose()?;
    // `core_env_filter` lets the crate's trace spans through for the logs. Exporting each of them
    // would cost more than the request.
    #[cfg(feature = "otel")]
    let subscriber = subscriber.with(otel.as_ref().map(|p| {
        tracing_opentelemetry::layer()
            .with_tracer(p.tracer(app_name))
            .with_filter(tracing_subscriber::filter::LevelFilter::INFO)
    }));

    subscriber.try_init()?;

    #[cfg(not(feature = "otel"))]
    {
        let _ = app_name;
        if otel_endpoint.is_some() {
            tracing::warn!("ignoring --otel-endpoint: built without the `otel` feature");
        }
    }
    Ok(State {
        #[cfg(feature = "otel")]
        otel,
    })
}

/// Flushes the queued spans and stops the exporter. This waits on a blocking thread, because the
/// exporter's tonic connection runs on this runtime and cannot send while its thread is blocked.
#[cfg_attr(not(feature = "otel"), allow(clippy::unused_async))]
pub async fn shutdown(state: State) {
    #[cfg(not(feature = "otel"))]
    let _ = state;
    #[cfg(feature = "otel")]
    if let Some(provider) = state.otel {
        match tokio::task::spawn_blocking(move || provider.shutdown()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!("failed to flush the last spans: {e}"),
            Err(e) => tracing::warn!("the trace provider shutdown panicked: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::{Router, body::Body, http::Request, routing::get};
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;

    use super::trace_layer;

    #[tokio::test]
    async fn quiet_paths_get_no_span() {
        async fn has_span() -> String {
            (!tracing::Span::current().is_none()).to_string()
        }
        let subscriber = tracing_subscriber::registry();
        let _guard = tracing::subscriber::set_default(subscriber);
        let app = Router::new()
            .route("/ready", get(has_span))
            .route("/api", get(has_span))
            .layer(trace_layer());

        for (path, expected) in [("/ready", "false"), ("/api", "true")] {
            let res = app
                .clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let body = res.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(body, expected, "{path}");
        }
    }

    #[cfg(feature = "otel")]
    #[tokio::test]
    async fn requests_join_and_record_the_trace_in_traceparent() {
        use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        use tracing_subscriber::layer::SubscriberExt as _;

        async fn current_trace() -> String {
            let cx = tracing::Span::current().context();
            let span = cx.span();
            let sc = span.span_context();
            format!("{} sampled={}", sc.trace_id(), sc.is_sampled())
        }

        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        let provider = super::provider_builder().build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        let _guard = tracing::subscriber::set_default(subscriber);

        let app = Router::new()
            .route("/api", get(current_trace))
            .layer(trace_layer());
        let req = Request::get("/api")
            .header(
                "traceparent",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
            )
            .body(Body::empty())
            .unwrap();
        let body = app
            .oneshot(req)
            .await
            .unwrap()
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();

        // The parent is unsampled; we record it anyway.
        assert_eq!(body, "4bf92f3577b34da6a3ce929d0e0e4736 sampled=true");
    }
}
