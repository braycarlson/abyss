mod config;

use std::net::SocketAddr;

use abyss_static::Names;
use abyss_store::Store;
use anyhow::Context;
use rift::{RiotApi, RiotApiConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let environment = dotenvy::dotenv();

    init_tracing();

    match environment {
        Err(dotenvy::Error::LineParse(..)) => {
            tracing::warn!(".env has an invalid line; the variables after it are not loaded");
        }
        Err(error) if !error.not_found() => {
            tracing::warn!(error = %error, ".env is not readable");
        }
        _ => {}
    }

    // Serve connects without running migrations: schema changes are the
    // collector's job, so the public-facing binary needs no DDL power.
    let store = Store::connect(&config::database_url()).await?;

    let names = load_names().await;
    let riot = build_api();

    if riot.is_some() {
        tracing::info!("riot id lookup enabled");
    } else {
        tracing::info!("no api key; riot id lookup disabled");
    }

    let addr: SocketAddr = config::address().parse().context("invalid ABYSS_ADDR")?;

    let api_config = config::api_config()?;
    let key_type = config::riot_key_type()?;

    if api_config.bearer_token.is_none() {
        tracing::warn!(
            "ABYSS_API_TOKEN unset; reads and player refresh are public, other mutating routes 403"
        );
    }

    if key_type != "production" {
        tracing::warn!(
            key_type,
            "riot policy: public products require a production api key; \
             do not expose this service to the internet on this key"
        );
    }

    tracing::info!(
        mutating_auth = api_config.bearer_token.is_some(),
        cors_origin = api_config.cors_origin.as_str(),
        rate_limit_per_minute = api_config.rate_limit_per_minute,
        dragon_rate_limit_per_minute = api_config.dragon_rate_limit_per_minute,
        riot_rate_limit_per_minute = api_config.riot_rate_limit_per_minute,
        concurrent_requests_max = api_config.concurrent_requests_max,
        trusted_proxy = api_config.trusted_proxy,
        "api hardening"
    );

    abyss_api::serve(store, names, riot, addr, api_config, shutdown_signal()).await?;

    tracing::info!("serve stopped");

    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};

    let ctrl_c = tokio::signal::ctrl_c();

    match signal(SignalKind::terminate()) {
        Ok(mut terminate) => {
            tokio::select! {
                _ = ctrl_c => {}
                _ = terminate.recv() => {}
            }
        }
        Err(error) => {
            tracing::warn!(error = %error, "sigterm handler unavailable; ctrl-c only");

            let _ = ctrl_c.await;
        }
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    tracing_subscriber::fmt().with_env_filter(filter).init();
}

async fn load_names() -> Names {
    match Names::load().await {
        Ok(names) => {
            tracing::info!(patch = names.patch(), "loaded static data");

            names
        }
        Err(error) => {
            tracing::warn!(error = %error, "static data unavailable; serving ids without names");

            Names::default()
        }
    }
}

fn build_api() -> Option<RiotApi> {
    let config = RiotApiConfig::from_env().ok()?;

    RiotApi::new(config).ok()
}
