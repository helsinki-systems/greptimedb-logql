use std::process::ExitCode;

use clap::Parser as _;
use greptime_logql::{
    api,
    config::Args,
    engine::Engine,
    greptime::{Client, SchemaCache},
    telemetry,
};
use tokio::signal::unix::{SignalKind, signal};
use tower_http::compression::CompressionLayer;

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let telemetry = match telemetry::init(args.otel_endpoint.as_deref(), env!("CARGO_PKG_NAME")) {
        Ok(state) => state,
        Err(e) => {
            eprintln!("failed to set up logging: {e}");
            return ExitCode::FAILURE;
        }
    };
    let result = run(args).await;
    if let Err(e) = &result {
        tracing::error!("{e}");
    }
    telemetry::shutdown(telemetry).await;
    if result.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new(&args.greptime)?;
    let schema = SchemaCache::new(client.clone(), args.greptime);
    let app = api::router(Engine::new(client, schema, args.limits))
        .layer(telemetry::trace_layer())
        .layer(CompressionLayer::new());

    let listener = tokio::net::TcpListener::bind(args.listen)
        .await
        .map_err(|e| format!("failed to listen on {}: {e}", args.listen))?;
    let mut sigterm = signal(SignalKind::terminate())?;
    tracing::info!("listening on {}", listener.local_addr()?);

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = sigterm.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            tracing::info!("shutting down");
        })
        .await?;
    Ok(())
}
