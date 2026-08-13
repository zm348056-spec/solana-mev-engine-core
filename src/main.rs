use std::env;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use dashmap::DashMap;
use futures_util::StreamExt;
use solana_client::nonblocking::pubsub_client::PubsubClient;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_rpc_client_api::config::WithSignatureRequest;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use tokio::sync::broadcast;
use tracing::{error, info, warn};

const DEFAULT_PROGRAMS: &str = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc";
const TICK_INTERVAL_MS: u64 = 400;

#[derive(Debug, Clone)]
struct Config {
    rpc_url: String,
    wss_url: String,
    programs: Vec<Pubkey>,
    scan_batch: usize,
}

impl Config {
    fn from_env() -> Result<Self> {
        let rpc_url = env::var("SOLANA_RPC_URL")
            .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string());
        let wss_url = env::var("SOLANA_WSS_URL")
            .unwrap_or_else(|_| "wss://api.mainnet-beta.solana.com/".to_string());
        let programs = env::var("SCAN_PROGRAMS")
            .unwrap_or_else(|_| DEFAULT_PROGRAMS.to_string())
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.parse::<Pubkey>())
            .collect::<Result<Vec<_>, _>>()
            .context("invalid pubkey in SCAN_PROGRAMS")?;
        let scan_batch = env::var("SCAN_BATCH")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(64);
        Ok(Self {
            rpc_url,
            wss_url,
            programs,
            scan_batch,
        })
    }
}

async fn slot_ticker(rpc: Arc<RpcClient>, slot_tx: broadcast::Sender<u64>) {
    let mut interval = tokio::time::interval(Duration::from_millis(TICK_INTERVAL_MS));
    loop {
        interval.tick().await;
        match rpc.get_slot().await {
            Ok(slot) => {
                if slot_tx.send(slot).is_err() {
                    return;
                }
            }
            Err(err) => warn!(%err, "get_slot failed"),
        }
    }
}

async fn pubsub_listener(cfg: &Config, seen: Arc<DashMap<Signature, ()>>) -> Result<()> {
    let client = PubsubClient::new(&cfg.wss_url)
        .await
        .context("pubsub connect failed")?;
    let mut handles = Vec::new();
    for program in &cfg.programs {
        let (mut stream, _unsub) = client
            .program_subscribe(program, Some(CommitmentConfig::processed()))
            .await
            .with_context(|| format!("program_subscribe({program})"))?;
        let seen = Arc::clone(&seen);
        handles.push(tokio::spawn(async move {
            while let Some(response) = stream.next().await {
                match response {
                    Ok(payload) => {
                        let logs = payload.value.logs;
                        match payload.value.signature.parse::<Signature>() {
                            Ok(sig) if seen.insert(sig, ()).is_none() => {
                                let successful = count_successful_logs(&logs);
                                if successful > 0 {
                                    info!(%sig, successful, "swap batch observed");
                                }
                            }
                            _ => {}
                        }
                    }
                    Err(err) => warn!(%err, "program log stream error"),
                }
            }
        }));
    }
    for handle in handles {
        handle.await?;
    }
    Ok(())
}

async fn signature_scanner(
    cfg: Arc<Config>,
    rpc: Arc<RpcClient>,
    seen: Arc<DashMap<Signature, ()>>,
    mut slot_rx: broadcast::Receiver<u64>,
) -> Result<()> {
    let mut last_scan = 0u64;
    while let Ok(slot) = slot_rx.recv().await {
        if slot.saturating_sub(last_scan) < 10 {
            continue;
        }
        last_scan = slot;
        for program in &cfg.programs {
            let request = WithSignatureRequest {
                limit: Some(cfg.scan_batch as u64),
                ..WithSignatureRequest::default()
            };
            match rpc.get_signatures_for_address(program, request).await {
                Ok(signatures) => {
                    for status in signatures {
                        if seen.insert(status.signature, ()).is_none() {
                            info!(sig = %status.signature, slot, "new signature observed");
                        }
                    }
                }
                Err(err) => warn!(%err, %program, "get_signatures_for_address failed"),
            }
        }
    }
    Ok(())
}

fn count_successful_logs(logs: &[String]) -> usize {
    logs.iter().filter(|line| line.contains("success")).count()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cfg = Arc::new(Config::from_env()?);
    let rpc = Arc::new(RpcClient::new_with_commitment(
        cfg.rpc_url.clone(),
        CommitmentConfig::processed(),
    ));
    let seen: Arc<DashMap<Signature, ()>> = Arc::new(DashMap::new());

    let (slot_tx, slot_rx) = broadcast::channel(16);

    let ticker = tokio::spawn(slot_ticker(Arc::clone(&rpc), slot_tx));
    let listener = tokio::spawn(pubsub_listener(&cfg, Arc::clone(&seen)));
    let scanner = tokio::spawn(signature_scanner(
        Arc::clone(&cfg),
        Arc::clone(&rpc),
        Arc::clone(&seen),
        slot_rx,
    ));

    match tokio::select! {
        result = ticker => result,
        result = listener => result?,
        result = scanner => result?,
    } {
        Ok(()) => {}
        Err(err) => error!(%err, "pipeline task terminated"),
    }
    Ok(())
}
