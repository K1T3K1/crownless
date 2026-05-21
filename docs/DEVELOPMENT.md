# Crownless — Developer Guide

> Two-developer guide covering project structure, work dependency graph, dev assignments, and next steps.

---

## Table of Contents

1. [Project Structure](#project-structure)
2. [Crate Dependency Graph](#crate-dependency-graph)
3. [Work Dependency Graph & Parallel Tracks](#work-dependency-graph--parallel-tracks)
4. [Dev Assignments](#dev-assignments)
5. [Phase-by-Phase Next Steps](#phase-by-phase-next-steps)
6. [Recommended Reading for Dev B (Python → Rust)](#recommended-reading-for-dev-b)
7. [Engineering Standards](#engineering-standards)

---

## Project Structure

```
crownless/
├── Cargo.toml                        # Workspace root — shared deps & release profiles
├── Cargo.lock
├── .cargo/
│   └── config.toml                   # Per-target RUSTFLAGS (AVX2 on x86, NEON on ARM)
│
├── crates/
│   ├── crownless-core/               # ★ Start here — all other crates depend on this
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── error.rs              # BrokerError, Result<T>
│   │       ├── message.rs            # AMQP message sections (Header, Properties, Body…)
│   │       ├── node.rs               # NodeAddress, NodeKind (Queue/Topic/Exchange…)
│   │       ├── types.rs              # Primitive AMQP types, DeliveryTag, LinkRole…
│   │       └── config.rs             # BrokerConfig, VhostConfig, ClusterConfig
│   │
│   ├── crownless-proto/              # Wire codec — touch only after core is stable
│   │   └── src/
│   │       └── lib.rs                # AMQP 1.0 frame parser/encoder + 0-9-1 compat
│   │
│   ├── crownless-transport/          # Network layer — after proto is stable
│   │   └── src/
│   │       └── lib.rs                # TCP accept, TLS, connection FSM, buffer pool
│   │                                 # Feature flag `io-uring` enables tokio-uring path
│   │
│   ├── crownless-broker/             # Routing engine — after transport + storage
│   │   └── src/
│   │       └── lib.rs                # Queues, topics, exchanges, subscriptions, DLQ
│   │
│   ├── crownless-storage/            # Persistence — after core
│   │   └── src/
│   │       └── lib.rs                # WAL writer/reader, mmap segments, compaction
│   │
│   ├── crownless-cluster/            # Distributed consensus — after storage
│   │   └── src/
│   │       └── lib.rs                # Raft (openraft), membership, consistent-hash ring
│   │
│   ├── crownless-auth/               # Auth & RBAC — after core
│   │   └── src/
│   │       └── lib.rs                # Credentials, RBAC trie, SASL, JWT, cloud adapters
│   │                                 # Feature flags: azure-identity, aws-iam, gcp-workload-identity
│   │
│   ├── crownless-api/                # Management API — after broker
│   │   └── src/
│   │       └── lib.rs                # axum REST: vhosts/queues/connections/users + WS
│   │
│   ├── crownless-metrics/            # Observability — no deps (start anytime)
│   │   └── src/
│   │       └── lib.rs                # Prometheus registry, OTel tracer, tracing-subscriber
│   │
│   └── crownless-server/             # Binary — wires everything together (last)
│       └── src/
│           └── main.rs               # clap CLI, figment config, startup orchestration
│
├── k8s/
│   ├── helm/crownless/
│   │   ├── Chart.yaml
│   │   ├── values.yaml
│   │   └── templates/               # StatefulSet, Service, ConfigMap, PDB, ServiceMonitor
│   └── manifests/                   # Raw K8s YAML for dev/CI environments
│
├── benches/
│   └── throughput.rs                # Criterion benchmarks (publish/consume, epoll vs io_uring)
│
├── tests/
│   └── integration/                 # End-to-end: connect, publish, consume, cluster failover
│
└── docs/
    └── DEVELOPMENT.md               # ← you are here
```

---

## Crate Dependency Graph

Internal dependencies only (arrows = "depends on"):

```
crownless-server
  ├── crownless-broker
  │     ├── crownless-transport
  │     │     ├── crownless-proto
  │     │     │     └── crownless-core  ← root
  │     │     └── crownless-auth
  │     │           └── crownless-core
  │     └── crownless-storage
  │           └── crownless-core
  ├── crownless-cluster
  │     └── crownless-storage
  ├── crownless-api
  │     └── crownless-broker
  ├── crownless-auth
  └── crownless-metrics            ← no internal deps (standalone)
```

**Rule:** never introduce a dependency that creates a cycle.
`crownless-core` must remain dependency-free.

---

## Work Dependency Graph & Parallel Tracks

Read as: an item cannot start until all items it points to are ✅.
**Bold border = critical path.**

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│  PHASE 0 — Can start immediately (no prerequisites)                             │
│                                                                                 │
│  ┌──────────────────────────────┐    ┌──────────────────────────────┐           │
│  │  core-message-model  [Dev A] │    │  metrics-registry    [Dev B] │           │
│  └──────────────┬───────────────┘    └──────────────────────────────┘           │
└─────────────────┼───────────────────────────────────────────────────────────────┘
                  │
                  ▼ (core done — unlocks 3 parallel streams)
┌─────────────────────────────────────────────────────────────────────────────────┐
│  PHASE 1 — Three independent tracks start in parallel                          │
│                                                                                 │
│  ── Track A1 (Dev A) ──────────────────────────────────────────────────────    │
│  ┌────────────────────┐   ┌─────────────────────┐   ┌──────────────────────┐  │
│  │ proto-amqp10-codec │──▶│ transport-accept     │──▶│ transport-io-uring   │  │
│  └────────────────────┘   └─────────────────────┘   └──────────────────────┘  │
│                                     │                                           │
│  ── Track A2 (Dev A) ──────────────┼────────────────────────────────────────  │
│  ┌────────────────────┐            │                                           │
│  │ storage-wal        │────────────┤ (both feed broker-queue)                  │
│  ├────────────────────┤            │                                           │
│  │ storage-compaction │ (parallel  │                                           │
│  │ after storage-wal) │ with A1)   │                                           │
│  └────────────────────┘            │                                           │
│                                    │                                           │
│  ── Track B1 (Dev B) ─────────────┼────────────────────────────────────────  │
│  ┌────────────────────┐            │                                           │
│  │ auth-rbac  [Dev A] │            │  ← Dev A writes the trait/engine;         │
│  └──────────┬─────────┘            │    Dev B implements credential types      │
│             │                      │                                           │
│    ┌────────┴──────┐ ┌──────────┐  │                                           │
│    │ auth-creds [B]│ │ auth-jwt │  │                                           │
│    └───────────────┘ │   [B]    │  │                                           │
│                      └──────────┘  │                                           │
└────────────────────────────────────┼────────────────────────────────────────  ┘
                                     │
                                     ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│  PHASE 2 — Broker engine (transport-accept + storage-wal both done)            │
│                                                                                 │
│  ┌──────────────────────────────────────────────────────────────────────────┐  │
│  │  broker-queue  [Dev A]  ← core of the broker; all higher work blocks on  │  │
│  └──────────┬──────────────────────────────────────────────────────────────┘  │
│             │                                                                   │
│    ┌────────┴──────────┐  ┌───────────────┐  ┌─────────────────┐              │
│    │ broker-topic  [B] │  │broker-exchange│  │ perf-benchmarks │              │
│    └───────────────────┘  │     [B]       │  │     [B]         │              │
│                           └───────────────┘  └─────────────────┘              │
└─────────────────────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│  PHASE 3 — API, Cluster, and Server wiring (parallel)                          │
│                                                                                 │
│  ┌────────────────────┐  ┌────────────────────┐  ┌──────────────────────────┐ │
│  │ api-management [B] │  │  cluster-raft  [A] │  │ api-prometheus       [B] │ │
│  └────────────────────┘  ├────────────────────┤  └──────────────────────────┘ │
│                          │cluster-partitioning│                                │
│                          │        [A]         │                                │
│                          └────────────────────┘                                │
│                                                                                │
│  server-startup [A]  ← wires broker + auth-credentials + metrics              │
└─────────────────────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│  PHASE 4 — Deployment & Polish                                                 │
│                                                                                 │
│  ┌────────────────┐  ┌──────────────────────┐  ┌──────────────────────────┐   │
│  │ k8s-helm   [B] │  │ cloud-identity   [A] │  │  proto-amqp091-compat    │   │
│  └────────────────┘  └──────────────────────┘  │  (0-9-1 compat)     [A] │   │
│                                                 └──────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────────┘
```

### Parallel Work Matrix (who can work simultaneously)

| Phase | Dev A doing | Dev B doing |
|-------|-------------|-------------|
| 0 | core-message-model | metrics-registry |
| 1a | proto-amqp10-codec | auth-credentials (drafting interfaces) |
| 1b | storage-wal | auth-jwt |
| 1c | transport-accept | broker-topic (design/doc) |
| 1d | auth-rbac | Read codebase, write tests for core |
| 2 | broker-queue | broker-exchange (starts when broker-queue API is drafted) |
| 3a | cluster-raft | api-management |
| 3b | cluster-partitioning | api-prometheus, perf-benchmarks |
| 3c | server-startup | k8s-helm |
| 4 | cloud-identity | AMQP client conformance testing |

**Critical path (longest chain, blocks everything):**
```
core-message-model
  → proto-amqp10-codec
    → transport-accept
      → broker-queue
        → server-startup
```
Estimated: 5 sequential milestones. Everything else can be parallelised around this spine.

---

## Dev Assignments

### Dev A — Rust/Distributed Systems Lead

Owns the critical path and all distributed infrastructure.

| Task | Crate | Blocks |
|------|-------|--------|
| AMQP message model, error types, config | `crownless-core` | everything |
| AMQP 1.0 binary codec | `crownless-proto` | transport |
| TCP/TLS accept loop + connection FSM | `crownless-transport` | broker |
| WAL + mmap storage segments | `crownless-storage` | broker, cluster |
| RBAC engine + Authenticator trait | `crownless-auth` | server-startup |
| Core queue engine | `crownless-broker` | api, server |
| Raft + consistent-hash partitioning | `crownless-cluster` | production readiness |
| io_uring feature gate + benchmark | `crownless-transport` | perf |
| Server startup wiring | `crownless-server` | deployment |
| Cloud identity adapters (Phase 4) | `crownless-auth` | SaaS |
| AMQP 0-9-1 compat layer (Phase 4) | `crownless-proto` | migration |

**Suggested order:**
`core` → `proto (1.0)` → `storage-wal` → `transport` → `auth-rbac` → `broker-queue` → `cluster-raft` → `server-startup` → polish

---

### Dev B — Python Senior / Rust Learner

Owns satellite features with increasing Rust complexity. Each task is a deliberate learning step.

| Task | Crate | Learning Goal |
|------|-------|---------------|
| Metrics init (tracing, OTel, Prometheus) | `crownless-metrics` | crate ecosystem, no async needed |
| JWT token validator | `crownless-auth` | traits, error handling, external crate |
| Static credential store (SASL PLAIN) | `crownless-auth` | async fn, `impl Trait`, `thiserror` |
| Topic fan-out engine | `crownless-broker` | `Arc<RwLock<>>`, ownership in async |
| Exchange routing trie (wildcard) | `crownless-broker` | data structures, pattern matching |
| REST management API | `crownless-api` | axum, `Router`, `State`, `Json` |
| Prometheus `/metrics` endpoint | `crownless-api` | wiring existing crate |
| Criterion benchmarks | `benches/` | profiling, `async_tokio` benches |
| Helm chart templates | `k8s/helm/` | K8s, StatefulSet, headless Service |
| Integration test harness | `tests/integration/` | test structure, async test patterns |

**Learning path rationale:** metrics → auth (no network, pure logic) → broker features (async + shared state) → API (full-stack async web) → infra (K8s). Each step builds on the previous.

---

## Phase-by-Phase Next Steps

### Phase 0 — Foundation _(start now, parallel)_

**Dev A:**
1. Implement `crownless-core`:
   - `message.rs` — all 7 AMQP 1.0 sections with full `AmqpValue` type system
   - `error.rs` — `BrokerError` variants for every subsystem
   - `node.rs` — `NodeAddress`, `NodeKind`, routing key types
   - `config.rs` — `BrokerConfig`, `VhostConfig`, `ClusterConfig` with `Default` + validation
   - `types.rs` — `DeliveryTag`, `Channel`, `Handle`, settle modes, link roles
2. Write unit tests for all types (no async needed here)
3. Decide and document the `Authenticator` trait shape — Dev B needs it before Phase 1

**Dev B:**
1. Implement `crownless-metrics`:
   - Init `tracing-subscriber` with JSON formatter and `RUST_LOG` env filter
   - Set up `prometheus-client` registry with a `MetricsHandle` struct
   - Stub OTel OTLP exporter (feature-flagged, off by default)
   - Expose a `init_metrics(config) -> MetricsHandle` public API
2. Read `crownless-core` as Dev A writes it — understand the message model
3. Rust resources: _The Book_ ch. 1–10, _Rust async book_ ch. 1–3

---

### Phase 1 — Wire Protocol + Storage + Auth Primitives

**Dev A (sequential):**
1. `crownless-proto` — AMQP 1.0 codec:
   - Frame reader: parse 8-byte header → dispatch on frame type
   - AMQP type system decoder: all codes 0x00–0xf0 using `bytes::Buf`
   - Performative decoder: OPEN, BEGIN, ATTACH, TRANSFER, FLOW, DISPOSITION, DETACH, END, CLOSE
   - SASL frame codec (mechanisms, init, challenge, response, outcome)
   - Zero-copy: never clone `Bytes` on the decode path
   - Property-based fuzz tests with `proptest`
2. `crownless-storage` — WAL:
   - `Segment`: fixed-size mmap file, append-only, CRC32 per record
   - `SegmentManager`: roll new segment when current fills, index offset→segment
   - `WalWriter` / `WalReader` async traits
   - Recovery: replay uncommitted records on startup
3. `crownless-transport` — TCP accept:
   - `SO_REUSEPORT` listener per worker thread
   - `TCP_NODELAY` always on
   - TLS via `tokio-rustls` with `rustls::ServerConfig`
   - Connection FSM: `Negotiating → SaslAuth → Open → Active → Closing → Closed`
   - Pre-allocated buffer pool (SLAB of 4 KiB + 64 KiB buffers)
4. `crownless-auth` — RBAC engine:
   - `Authenticator` trait: `async fn authenticate(&self, credential: Credential) -> Result<Identity>`
   - `AuthorizationPolicy` trait: `fn check(&self, identity: &Identity, action: Action, target: &NodeAddress) -> bool`
   - Scope hierarchy enforced in the trie
   - Deny-by-default; audit log every denied action via `tracing::warn!`

**Dev B (can run alongside A):**
1. Study `crownless-proto` stub — understand what the codec produces before implementing consumers
2. `crownless-auth` — after Dev A publishes the `Authenticator` trait:
   - `StaticCredentialStore`: load username/password pairs from config, `bcrypt` verify
   - `JwtValidator`: validate HS256/RS256 JWTs, extract scope claims as `NodeAddress` set
3. Write thorough doc-comments (///) on every public type in `crownless-core` — forces deep reading

---

### Phase 2 — Broker Engine

**Dev A:**
1. `crownless-broker` — queue engine:
   - `Queue` struct: `flume` channel as the internal ring, configurable depth
   - Consumer round-robin with credit tracking (`LinkCredit` per consumer)
   - Durable queues: on publish, WAL write before in-memory enqueue
   - DLQ routing: on max-redelivery or TTL expiry, route to dead-letter queue
   - `QueueRegistry`: `DashMap<NodeAddress, Arc<Queue>>` — lock-free lookup
2. `transport-io-uring` feature:
   - Gate `tokio-uring` accept loop behind `#[cfg(feature = "io-uring")]`
   - Benchmark both paths with Criterion; document delta in `docs/benchmarks.md`

**Dev B (after broker-queue API is public):**
1. `crownless-broker` — topic fan-out:
   - `Topic` struct: `DashMap<SubscriptionId, Sender<Message>>`
   - `publish`: clone `Arc<Message>` to all subscribers (zero-copy body)
   - Handle slow consumers: drop or buffer based on policy
2. `crownless-broker` — exchange routing:
   - `Exchange` enum: `Direct | Topic | Fanout | Headers`
   - `BindingTrie` for topic exchange: `*` matches one word, `#` matches zero or more
   - Unit test: verify routing against RabbitMQ's documented examples
3. Criterion benchmarks: `benches/throughput.rs`
   - Single-producer/single-consumer baseline
   - 100 producers → 1 queue → 100 consumers
   - Publish 1M 1KiB messages, measure msg/s and p99 latency

---

### Phase 3 — API, Cluster, Server Wiring

**Dev A:**
1. `crownless-cluster` — Raft:
   - Define `ClusterStateMachine`: applies log entries to queue metadata + credential store
   - Peer discovery: read `<headless-service>` DNS SRV records in K8s; static list in dev
   - Implement `openraft::RaftStorage` backed by `crownless-storage` WAL
   - Leader lease reads; linearizable writes require quorum
2. `crownless-cluster` — partitioning:
   - Consistent-hash ring over node IDs
   - `partition_for(queue: &NodeAddress) -> NodeId` used by broker to route to owner
   - Rebalance on membership change; leader coordinates migration
3. `crownless-server` — startup:
   - `clap` CLI: `--config`, `--node-id`, `--peers`, `--data-dir`
   - `figment` config: TOML file + env var overrides (env takes precedence)
   - Init order: metrics → storage → auth → transport → broker → cluster → api
   - Graceful shutdown: SIGTERM → drain links → flush WAL → resign Raft leadership → exit

**Dev B (parallel):**
1. `crownless-api` — REST management API:
   - `GET/POST/DELETE /api/v1/vhosts`
   - `GET/POST/DELETE /api/v1/vhosts/{vhost}/queues`
   - `GET/POST/DELETE /api/v1/vhosts/{vhost}/exchanges`
   - `GET /api/v1/connections` (live connection list from transport)
   - `GET /api/v1/nodes` (cluster membership view)
   - Auth: Bearer JWT on all management routes, require `Instance.manage` scope
2. `crownless-api` — Prometheus endpoint:
   - `GET /metrics` — render `MetricsHandle` registry as text exposition format
3. K8s Helm chart (`k8s/helm/crownless/templates/`):
   - `StatefulSet`: 3 replicas, `volumeClaimTemplates` for WAL PVC, `lifecycle.preStop` for drain
   - `Service` (ClusterIP) + headless `Service` for Raft peer discovery
   - `ConfigMap` for `crownless.toml` defaults
   - `PodDisruptionBudget`: `minAvailable: 2` (preserve quorum)
   - `ServiceMonitor` for Prometheus Operator scrape

---

### Phase 4 — Hardening & SaaS Readiness

1. **AMQP 0-9-1 compat** (Dev A): protocol translator mapping 0-9-1 channel/class/method onto the 1.0 broker model; target: `amqplib` (Python) and `amqp` (Ruby) clients work without changes
2. **Cloud identity adapters** (Dev A): plug `azure-identity` (MSAL device/client-credential), `aws-iam` (SigV4/IRSA), `gcp-workload-identity` behind feature flags
3. **Multi-tenancy hardening** (Dev A): per-vhost quota enforcement in `QueueRegistry`; reject publish when storage quota hit
4. **Integration test suite** (Dev B): stand up a 3-node cluster in Docker Compose; test publish, consume, node failure, leader re-election, message persistence
5. **CI pipeline** (Dev B): GitHub Actions — `cargo build`, `cargo test`, `cargo clippy --deny warnings`, Criterion regression guard, multi-arch Docker build (`linux/amd64`, `linux/arm64`)
6. **Performanc

## Engineering Standards

- **No `unwrap()` or `expect()` outside tests** — propagate with `?` and `thiserror`
- **No `Arc<Mutex<>>` on hot paths** — use `DashMap`, `crossbeam-queue`, or `flume`
- **Every public type has `///` doc-comments** — enforced by `#![warn(missing_docs)]`
- **`cargo clippy --deny warnings`** passes on every PR
- **All async public functions are `#[tracing::instrument]`** annotated
- **Benchmarks run in CI** — fail PR if p99 regresses > 10%
- **Feature flags** for optional capabilities: `io-uring`, `azure-identity`, `aws-iam`, `gcp-workload-identity`, `jemalloc`, `mimalloc`
- **Conventional commits**: `feat:`, `fix:`, `perf:`, `docs:`, `test:`, `chore:`
