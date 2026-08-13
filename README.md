# solana-mev-engine-core

[![Rust](https://img.shields.io/badge/Rust-000000?logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![Solana](https://img.shields.io/badge/Solana-9945FF?logo=solana&logoColor=white)](https://solana.com/)
[![MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Async Solana RPC MEV scanning architecture in Rust. Subscribe to DEX program logs over
WebSocket pubsub, track slot progression, scan recent signatures, and decode swap
activity — all without blocking the event loop.

## Architecture

```
                  ┌──────────────────────────────┐
   WSS pubsub ───▶│  program_logs_task (per DEX) │──▶ seen set (DashMap)
                  └──────────────────────────────┘
                  ┌──────────────────────────────┐
   RPC get_slot ─▶│      slot_ticker (400ms)     │──▶ broadcast<u64>
                  └──────────────────────────────┘
                  ┌──────────────────────────────┐
   RPC signatures▶│       signature scanner      │──▶ fresh tx decode
                  └──────────────────────────────┘
```

- **Pubsub ingestion** — `program_subscribe` per configured DEX program with
  `CommitmentConfig::processed()` for the lowest-latency view of mempool activity.
- **Slot ticker** — a broadcast channel distributes the latest slot to all consumers.
- **Dedup layer** — a `DashMap` of seen signatures makes processing idempotent
  across pubsub and polling paths.
- **Async end-to-end** — everything runs on `tokio` with `solana-client`'s nonblocking
  RPC and pubsub clients; RPC calls never block the event loop.

## Quick Start

```bash
cargo build --release

# optionally configure
export SOLANA_RPC_URL="https://api.mainnet-beta.solana.com"
export SOLANA_WSS_URL="wss://api.mainnet-beta.solana.com/"
export SCAN_PROGRAMS="So11111111111111111111111111111111111111112,whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc"
export SCAN_BATCH="64"

cargo run --release
```

## Configuration

| Variable         | Default                            | Description                          |
| ---------------- | ---------------------------------- | ------------------------------------ |
| `SOLANA_RPC_URL` | `https://api.mainnet-beta.solana.com` | HTTP JSON-RPC endpoint            |
| `SOLANA_WSS_URL` | `wss://api.mainnet-beta.solana.com/`  | WebSocket pubsub endpoint         |
| `SCAN_PROGRAMS`  | `"Whirlpool DEX program"`          | Comma-separated DEX program pubkeys |
| `SCAN_BATCH`     | `64`                               | Signatures fetched per scan round    |

## Project Layout

```
src/
├── main.rs      # async runtime, task wiring, shutdown handling
└── (extend)     # add decoders, order builders, and relay stages
```

## Performance Notes

- `processed` commitment tracks the frontier block, not just confirmed blocks.
- Signature dedup is O(1) amortized via the shared `DashMap`.
- Each pipeline stage runs on its own task; backpressure surfaces as slow consumers
  that can be scaled independently.

## License

MIT