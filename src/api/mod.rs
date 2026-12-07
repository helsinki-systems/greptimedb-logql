//! Loki's HTTP query API, as Grafana's Loki datasource and Logs Drilldown use it.
//! See `docs/grafana-loki-api.md`.

mod handlers;
mod params;
mod response;
mod tail;

use axum::{
    Router,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};

use crate::{
    engine::{Engine, QueryError},
    greptime,
    logql::ParseError,
};

/// All Loki routes plus `/ready`.
pub fn router(engine: Engine) -> Router {
    use handlers as h;
    // Loki accepts GET and form POST everywhere.
    let api = Router::new()
        .route("/query", get(h::query).post(h::query))
        .route("/query_range", get(h::query_range).post(h::query_range))
        .route("/labels", get(h::labels).post(h::labels))
        .route(
            "/label/{name}/values",
            get(h::label_values).post(h::label_values),
        )
        .route("/series", get(h::series).post(h::series))
        .route("/index/stats", get(h::index_stats).post(h::index_stats))
        .route("/index/volume", get(h::volume).post(h::volume))
        .route(
            "/index/volume_range",
            get(h::volume_range).post(h::volume_range),
        )
        .route(
            "/detected_labels",
            get(h::detected_labels).post(h::detected_labels),
        )
        .route(
            "/detected_fields",
            get(h::detected_fields).post(h::detected_fields),
        )
        .route(
            "/detected_field/{name}/values",
            get(h::detected_field_values).post(h::detected_field_values),
        )
        .route("/patterns", get(h::patterns).post(h::patterns))
        .route("/drilldown-limits", get(h::drilldown_limits))
        .route("/status/buildinfo", get(h::buildinfo))
        .route("/format_query", get(h::format_query).post(h::format_query))
        .merge(
            Router::new()
                .route("/tail", get(tail::tail))
                .with_state(tail::Tails::new(engine.clone())),
        );
    Router::new()
        .nest("/loki/api/v1", api)
        .route("/ready", get(|| async { "ready" }))
        .with_state(engine)
}

/// A failed request; the body is the plain-text message, like Loki's.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ApiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    Internal(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        // 5xx are logged by the trace layer.
        match self {
            Self::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg),
            Self::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg),
        }
        .into_response()
    }
}

impl From<ParseError> for ApiError {
    fn from(e: ParseError) -> Self {
        Self::BadRequest(e.to_string())
    }
}

impl From<QueryError> for ApiError {
    fn from(e: QueryError) -> Self {
        match e {
            QueryError::BadRequest(msg) | QueryError::Limit(msg) => Self::BadRequest(msg),
            QueryError::Greptime(e) if rejected_as_invalid(&e) => Self::BadRequest(e.to_string()),
            QueryError::Greptime(e) => Self::Internal(e.to_string()),
        }
    }
}

/// GreptimeDB status codes for requests it refuses as invalid: `Unsupported`,
/// `InvalidArguments`, `InvalidSyntax`, `PlanQuery`.
fn rejected_as_invalid(e: &greptime::Error) -> bool {
    matches!(
        e,
        greptime::Error::Greptime {
            code: 1001 | 1004 | 2000 | 3000,
            ..
        }
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::{
        body::Body,
        http::{Request, header::CONTENT_TYPE},
    };
    use http_body_util::BodyExt as _;
    use serde_json::{Value, json};
    use tower::ServiceExt as _;

    use super::*;
    use crate::{
        config::{GreptimeConfig, Limits},
        greptime::{Client, SchemaCache},
    };

    /// An engine pointing at nothing; the requests below never reach GreptimeDB.
    fn app() -> Router {
        let cfg = GreptimeConfig {
            url: "http://127.0.0.1:9".parse().unwrap(),
            database: "public".into(),
            table: "logs".into(),
            line_column: "line".into(),
            username: None,
            password_file: None,
            timeout: Duration::from_secs(1),
            schema_refresh: Duration::from_secs(60),
        };
        let client = Client::new(&cfg).unwrap();
        router(Engine::new(
            client.clone(),
            SchemaCache::new(client, cfg),
            Limits::default(),
        ))
    }

    async fn send(req: Request<Body>) -> (StatusCode, String) {
        let resp = app().oneshot(req).await.unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    /// Escapes what LogQL needs but URIs don't allow.
    async fn get(uri: &str) -> (StatusCode, String) {
        let uri = uri
            .replace('"', "%22")
            .replace('{', "%7B")
            .replace('}', "%7D")
            .replace('|', "%7C")
            .replace(' ', "%20");
        send(Request::get(uri).body(Body::empty()).unwrap()).await
    }

    async fn get_json(uri: &str) -> Value {
        let (status, body) = get(uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        serde_json::from_str(&body).unwrap()
    }

    #[tokio::test]
    async fn static_endpoints() {
        assert_eq!(get("/ready").await, (StatusCode::OK, "ready".into()));
        assert_eq!(
            get_json("/loki/api/v1/patterns?query={a=\"b\"}").await,
            json!({"status": "success", "data": []})
        );
        assert_eq!(
            get_json("/loki/api/v1/drilldown-limits").await,
            json!({
                "limits": {
                    "retention_period": "0s",
                    "max_entries_limit_per_query": 5000,
                    "volume_enabled": true,
                    "discover_log_levels": true,
                },
                "pattern_ingester_enabled": false,
                "version": "3.6.0",
            })
        );
        assert_eq!(
            get_json("/loki/api/v1/status/buildinfo").await["version"],
            "3.6.0"
        );
    }

    #[tokio::test]
    async fn format_query() {
        let got =
            get_json("/loki/api/v1/format_query?query=sum%20by(a)(rate({a=%22b%22}|=%22x%22[1m]))")
                .await;
        assert_eq!(
            got,
            json!({"status": "success", "data": "sum by (a) (rate({a=\"b\"} |= \"x\" [1m]))"})
        );

        // Form bodies work like query strings.
        let req = Request::post("/loki/api/v1/format_query")
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Body::from("query=%7Ba%3D%22b%22%7D"))
            .unwrap();
        assert_eq!(
            send(req).await,
            (
                StatusCode::OK,
                r#"{"status":"success","data":"{a=\"b\"}"}"#.into()
            )
        );
    }

    #[tokio::test]
    async fn bad_requests() {
        for (uri, want) in [
            ("/loki/api/v1/query_range?query={a=", "parse error at 3"),
            ("/loki/api/v1/query_range", "parse error at 0"),
            (
                "/loki/api/v1/query_range?query={a=\"b\"}&start=yesterday",
                r#"invalid parameter "start""#,
            ),
            (
                "/loki/api/v1/query_range?query={a=\"b\"}&start=20&end=10",
                "end timestamp must not be before",
            ),
            (
                "/loki/api/v1/query_range?query={a=\"b\"}&start=-9223372036854775807&end=9223372036854775807&step=100y",
                "between 1970 and 2116",
            ),
            (
                "/loki/api/v1/query?query=rate({a=\"b\"}[290y] offset 290y)",
                "range plus offset",
            ),
            (
                "/loki/api/v1/query_range?query={a=\"b\"}&step=1ms",
                "maximum resolution of 11000",
            ),
            (
                "/loki/api/v1/query_range?query={a=\"b\"}&step=0",
                "zero or negative",
            ),
            (
                "/loki/api/v1/query_range?query={a=\"b\"}&direction=sideways",
                r#"invalid parameter "direction""#,
            ),
            (
                "/loki/api/v1/query?query={a=\"b\"}&limit=0",
                "limit must be a positive value",
            ),
            (
                "/loki/api/v1/query?query={a=\"b\"}&time=x",
                r#"invalid parameter "time""#,
            ),
            ("/loki/api/v1/labels?query={a", "parse error"),
            (
                "/loki/api/v1/label/job/values?end=nope",
                r#"invalid parameter "end""#,
            ),
            (
                "/loki/api/v1/series?match[]={a=\"b\"}&match[]=sum(x)",
                "parse error",
            ),
            ("/loki/api/v1/index/stats", "parse error"),
            (
                "/loki/api/v1/index/volume?query=count_over_time({a=\"b\"}[1m])",
                "expected a log query",
            ),
            (
                "/loki/api/v1/index/volume_range?query={a=\"b\"}&step=x",
                r#"invalid parameter "step""#,
            ),
            ("/loki/api/v1/detected_labels?query=}", "parse error"),
            ("/loki/api/v1/detected_fields", "parse error"),
            (
                "/loki/api/v1/detected_field/x/values?query={a=\"b\"}&limit=x",
                r#"invalid parameter "limit""#,
            ),
            ("/loki/api/v1/format_query?query=rate(", "parse error"),
            (
                "/loki/api/v1/tail?query=count_over_time({a=\"b\"}[1m])",
                "expected a log query",
            ),
            (
                "/loki/api/v1/tail?query={a=\"b\"}&delay_for=6",
                "delay_for can't be greater than 5",
            ),
            (
                "/loki/api/v1/tail?query={a=\"b\"}&delay_for=x",
                r#"invalid parameter "delay_for""#,
            ),
            // Valid, but not a websocket request
            (
                "/loki/api/v1/tail?query={a=\"b\"}",
                "Connection header did not include 'upgrade'",
            ),
        ] {
            let (status, body) = get(uri).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert!(body.contains(want), "{uri}: {body}");
        }
    }

    #[test]
    fn error_status() {
        let greptime = |code| {
            QueryError::Greptime(greptime::Error::Greptime {
                code,
                msg: "x".into(),
            })
        };
        for (err, want) in [
            (QueryError::BadRequest("x".into()), StatusCode::BAD_REQUEST),
            (QueryError::Limit("x".into()), StatusCode::BAD_REQUEST),
            (greptime(2000), StatusCode::BAD_REQUEST),
            (greptime(3000), StatusCode::BAD_REQUEST),
            (greptime(1003), StatusCode::INTERNAL_SERVER_ERROR),
            (
                QueryError::Greptime(greptime::Error::Decode("x".into())),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ] {
            assert_eq!(ApiError::from(err).into_response().status(), want);
        }
    }
}
