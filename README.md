<h1><picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/banner-dark.svg">
  <img src=".github/banner-light.svg" alt="Portunus: Rust building blocks for peer-to-peer systems" width="100%">
</picture></h1>

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25599228.svg)](https://doi.org/10.5281/zenodo.25599228)

**Rust building blocks for peer-to-peer systems, with a gRPC control plane.**

Portunus breaks a BitTorrent-style engine into small crates you can use on their own: a strict bencode parser, a UDP tracker client, a peer wire protocol, crash-safe storage and a job scheduler. Every crate assumes the network is hostile, so every input, queue and buffer has a limit.

## Why it's interesting

- **Zero-copy parsing with hard limits.** Bencode values borrow from the input. Size, depth, entry count and string length are each capped, so a malicious file can't exhaust memory.
- **Storage that survives a crash.** The journal checksums every record, syncs on each append, and trims a half-written tail when it reopens.
- **No accidental overwrites.** Verified content is written to a temporary file, synced, then linked into place by its hash.
- **A tracker client built for bad networks.** BEP 15 over UDP, with a fresh transaction ID per attempt, capped backoff, deadlines and cancellation.
- **No `unsafe`.** It is forbidden across the whole workspace.

## How it fits together

```mermaid
flowchart LR
  subgraph Control plane
    C[gRPC client] --> A[Auth and admission] --> E[Engine] --> M[Live metrics] --> C
  end
  subgraph Data plane
    B[bencode] --> D[discovery] --> T[transport] --> S[verified storage]
  end
```

| Crate | What it does |
|---|---|
| `portunus-bencode` | Borrowed, spanned and incremental parsing, Serde support, canonical encoding |
| `portunus-discovery` | Peer discovery and the UDP tracker client |
| `portunus-transport` | Handshake, peer messages, framed sessions, bounded queues |
| `portunus-storage` | Piece checks, chunk assembly, journal, content store, quotas |
| `portunus-engine` | Job ownership, scheduling, retries, cancellation, snapshots |
| `portunus-proto` | The versioned `portunus.v1` gRPC contract |
| `portunus-daemon` | The gRPC control service, with health checks, reflection and OpenTelemetry |

## Quick start

You need Rust and `protoc` (`brew install protobuf` or `apt install protobuf-compiler`).

```sh
git clone https://github.com/BSSE23029/portunus && cd portunus
cargo test --workspace
cargo run -p portunus-daemon
```

Then, from another terminal, talk to it with [`grpcurl`](https://github.com/fullstorydev/grpcurl):

```sh
grpcurl -plaintext 127.0.0.1:50051 list
grpcurl -plaintext -d '{"source":"demo","destination":"/tmp/demo.bin"}' \
  127.0.0.1:50051 portunus.v1.PortunusControl/AddTransfer
```

### Use one crate

```rust
use portunus_bencode::{parse, Value};

let value = parse(b"li7e4:spame")?;
assert_eq!(value, Value::List(vec![Value::Integer(7), Value::Bytes(b"spam")]));
```

## Testing

The suite includes property tests, crash recovery and injected failures. It runs offline, using only loopback or in-memory connections. There is also a fuzz target for the parser, and benchmarks:

```sh
cargo bench --workspace
```

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `PORTUNUS_ADDR` | `127.0.0.1:50051` | Listen address |
| `PORTUNUS_LOG` | `info` | Log level or filter |
| `PORTUNUS_BEARER_TOKEN` | off | Require a token on control calls. Use it behind TLS |
| `PORTUNUS_OTLP_ENDPOINT` | off | Send traces and metrics over OTLP/HTTP |

## Learn more

[The Systems Engineering Guide](docs/THEORY.md) explains the theory behind each crate, with diagrams.

Portunus is protocol infrastructure. Only share content you have the right to share.

Built by [Mukarram Raza](https://razadev.pages.dev/), software engineer. See it with the rest of my [work](https://razadev.pages.dev/work/#p-portunus).

## License

[MIT](LICENSE)
