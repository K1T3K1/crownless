# AMQP Protocol Reference

> Implementation guide for `crownless-proto`. Covers AMQP 1.0 (primary) and AMQP 0-9-1 (compat layer).
> Every section includes the relevant spec citation so you can cross-reference the official documents.

---

## Official Specification Links

### AMQP 1.0 (ISO/IEC 19464:2014 — OASIS Standard)

| Document | URL |
|---|---|
| **Complete spec (single PDF)** | https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-complete-v1.0-os.pdf |
| Part 0: Overview | https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-overview-v1.0-os.html |
| Part 1: Types (type system + encoding) | https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-types-v1.0-os.html |
| Part 2: Transport (frames, performatives, FSMs) | https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html |
| Part 3: Messaging (message sections, sources, targets) | https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html |
| Part 4: Transactions | https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transactions-v1.0-os.html |
| Part 5: Security (SASL) | https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-security-v1.0-os.html |

### AMQP 0-9-1

| Document | URL |
|---|---|
| **Full spec (PDF)** | https://www.rabbitmq.com/resources/specs/amqp0-9-1.pdf |
| RabbitMQ: Model Explained | https://www.rabbitmq.com/tutorials/amqp-concepts |
| RabbitMQ: Full Method Reference | https://www.rabbitmq.com/amqp-0-9-1-reference |
| RabbitMQ: Extensions to 0-9-1 | https://www.rabbitmq.com/extensions |

---

## Table of Contents

1. [Protocol Comparison](#1-protocol-comparison)
2. [AMQP 1.0 — Connection Model](#2-amqp-10--connection-model)
3. [AMQP 1.0 — Protocol Negotiation & SASL](#3-amqp-10--protocol-negotiation--sasl)
4. [AMQP 1.0 — Frame Wire Format](#4-amqp-10--frame-wire-format)
5. [AMQP 1.0 — Type System & Encoding](#5-amqp-10--type-system--encoding)
6. [AMQP 1.0 — Performatives (all fields)](#6-amqp-10--performatives)
7. [AMQP 1.0 — Message Sections](#7-amqp-10--message-sections)
8. [AMQP 1.0 — Flow Control & Credit](#8-amqp-10--flow-control--credit)
9. [AMQP 1.0 — Delivery & Settlement](#9-amqp-10--delivery--settlement)
10. [AMQP 1.0 — Connection Lifecycle (FSM)](#10-amqp-10--connection-lifecycle-fsm)
11. [AMQP 0-9-1 — Connection Model](#11-amqp-0-9-1--connection-model)
12. [AMQP 0-9-1 — Frame Wire Format](#12-amqp-0-9-1--frame-wire-format)
13. [AMQP 0-9-1 — Classes & Methods](#13-amqp-0-9-1--classes--methods)
14. [AMQP 0-9-1 — Exchange Types](#14-amqp-0-9-1--exchange-types)
15. [0-9-1 → 1.0 Compat Mapping](#15-0-9-1--10-compat-mapping)
16. [Rust Implementation Notes](#16-rust-implementation-notes)

---

## 1. Protocol Comparison

| Aspect | AMQP 1.0 | AMQP 0-9-1 |
|---|---|---|
| Standard body | OASIS / ISO/IEC 19464 | AMQP Working Group |
| Model | Peer-to-peer Links over Sessions | Broker-centric Channels |
| Topology defined by | Application (link addresses) | Broker (exchanges, queues, bindings) |
| Flow control | Per-link credit (receiver drives) | Channel-level `basic.qos` |
| Message format | 7 structured sections | Properties + opaque body |
| Authentication | SASL (built-in, negotiated) | SASL (connection start) |
| Transactions | Yes (coordinator/participant) | Yes (tx class, simple) |
| Routing | Application-defined at attach time | Exchange type determines routing |
| Used by | Azure SB, ActiveMQ Artemis, Qpid | RabbitMQ, LavinMQ, most AMQP libs |
| Crownless role | **Native protocol** | **Compat layer (migration path)** |

---

## 2. AMQP 1.0 — Connection Model

> Spec: Part 0 §2, Part 2 §2.1 — https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-overview-v1.0-os.html

AMQP 1.0 has a strict four-layer hierarchy:

```
┌─────────────────────────────────────────────────────────────┐
│  Container (a process — broker or client)                   │
│  Identified by a unique container-id string                 │
│                                                             │
│  ┌───────────────────────────────────────────────────────┐  │
│  │  Connection  (1 TCP socket)                           │  │
│  │  Negotiated: max-frame-size, channel-max, idle-timeout│  │
│  │                                                       │  │
│  │  ┌─────────────────────────────────────────────────┐  │  │
│  │  │  Session  (1 per channel, bidirectional)        │  │  │
│  │  │  Controls: incoming-window, outgoing-window     │  │  │
│  │  │                                                 │  │  │
│  │  │  ┌────────────────┐  ┌────────────────────────┐ │  │  │
│  │  │  │  Link (sender) │  │  Link (receiver)       │ │  │  │
│  │  │  │  source→target │  │  source→target         │ │  │  │
│  │  │  │  credit-based  │  │  credit-based          │ │  │  │
│  │  │  └────────────────┘  └────────────────────────┘ │  │  │
│  │  └─────────────────────────────────────────────────┘  │  │
│  └───────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

**Key concepts:**
- **Container**: Any process participating in AMQP (broker or client). Has a unique `container-id`.
- **Connection**: One TCP connection between two containers. Multiplexed into sessions via channel numbers.
- **Session**: A bidirectional conversation. Provides sequencing and flow control via transfer-id windows.
- **Link**: A unidirectional message channel. Has a `source` (where messages come from) and `target` (where they go).
- **Node**: A named entity inside a container that can be a source or target. In the broker: a queue, topic, or exchange.

Multiple sessions can share one connection. Multiple links can share one session. This is how a single TCP connection supports many concurrent message streams.

---

## 3. AMQP 1.0 — Protocol Negotiation & SASL

> Spec: Part 2 §2.2, Part 5 — https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-security-v1.0-os.html

### Handshake sequence

```
Client                                      Server
  │                                            │
  │──── TCP connect ──────────────────────────▶│
  │                                            │
  │  Option A: Plain AMQP (no TLS, no SASL)    │
  │──── "AMQP\x00\x01\x00\x00" ──────────────▶│  8-byte protocol header
  │◀─── "AMQP\x00\x01\x00\x00" ───────────────│  server echoes (or sends error header)
  │         ... performatives follow ...        │
  │                                            │
  │  Option B: TLS then AMQP                   │
  │──── "AMQP\x02\x01\x00\x00" ──────────────▶│  protocol id=2: TLS
  │◀─── "AMQP\x02\x01\x00\x00" ───────────────│
  │         TLS handshake                      │
  │──── "AMQP\x00\x01\x00\x00" ──────────────▶│  now AMQP over TLS
  │◀─── "AMQP\x00\x01\x00\x00" ───────────────│
  │                                            │
  │  Option C: SASL then AMQP (common)         │
  │──── "AMQP\x03\x01\x00\x00" ──────────────▶│  protocol id=3: SASL
  │◀─── "AMQP\x03\x01\x00\x00" ───────────────│
  │◀─── SASL-MECHANISMS {mechanisms}  ─────────│  server advertises SASL mechs
  │──── SASL-INIT {mechanism, initial-response}▶│  client picks one and sends credentials
  │◀─── SASL-OUTCOME {code=0 (ok)} ────────────│  code 0=ok, 1=auth, 2=sys, 3=sys-perm, 4=sys-temp
  │──── "AMQP\x00\x01\x00\x00" ──────────────▶│  now plain AMQP
  │         ... OPEN/BEGIN/ATTACH ...           │
```

### Protocol header format (8 bytes)
```
Offset  0  1  2  3  4       5        6      7
        A  M  Q  P  proto-id major   minor  revision
        41 4D 51 50  xx      01      00     00

proto-id: 00 = AMQP
          01 = (unused in 1.0)
          02 = TLS
          03 = SASL
```

### SASL frame type = 0x01
SASL frames use the same frame structure as AMQP frames (see §4) but with frame type byte = `0x01` and channel always `0`.

### SASL Performative descriptors
| Performative | Descriptor code |
|---|---|
| sasl-mechanisms | `0x40` |
| sasl-init | `0x41` |
| sasl-challenge | `0x42` |
| sasl-response | `0x43` |
| sasl-outcome | `0x44` |

### SASL PLAIN encoding
`initial-response` field = `\x00username\x00password` (null-separated, UTF-8)

### SASL SCRAM-SHA-256
Supported by RabbitMQ since 3.6. Requires multiple challenge/response rounds. See [RFC 5802](https://www.rfc-editor.org/rfc/rfc5802).

---

## 4. AMQP 1.0 — Frame Wire Format

> Spec: Part 2 §2.3 — https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html#doc-section-2-3

### Frame layout

All values are **big-endian**.

```
 Byte offset:  0     1     2     3     4     5     6     7
               ┌─────────────────────┐─────────────────────┐
               │   SIZE (uint32)     │ DOFF │ TYPE │CHANNEL │
               └─────────────────────┘──────────────────────┘
               │              FRAME BODY (variable)         │
               └─────────────────────────────────────────────┘

SIZE   (4 bytes) — total frame size in bytes including this header
DOFF   (1 byte)  — data offset: number of 4-byte words before the frame body
                   minimum value: 2 (= 8 bytes header)
TYPE   (1 byte)  — 0x00 = AMQP frame, 0x01 = SASL frame
CHANNEL(2 bytes) — session channel number (0–channel-max)
```

### Frame body
The body immediately follows the header (at byte offset `DOFF * 4`).
For an AMQP frame (type=0), the body contains a **described type** encoding the performative, followed optionally by message payload bytes.

```
Frame body = [performative: described-type] [payload: binary]*
```

A **empty frame** (heartbeat) has SIZE=8, DOFF=2, TYPE=0, CHANNEL=0, and no body.

### Important constraints
- `max-frame-size` is negotiated in OPEN. Neither peer may send a frame exceeding the *other's* advertised max.
- Recommended default: 131072 bytes (128 KiB). Minimum allowed: 512 bytes.
- A TRANSFER whose message exceeds `max-frame-size` must be split into multiple frames with `more=true` on all but the last.

---

## 5. AMQP 1.0 — Type System & Encoding

> Spec: Part 1 — https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-types-v1.0-os.html

Every encoded value starts with a **constructor byte** (the type code). For **described types** the constructor is `0x00` followed by a descriptor and then the value.

### Primitive type codes

| Type | Code(s) | Wire size | Notes |
|---|---|---|---|
| null | `0x40` | 0 bytes | no data follows |
| boolean true | `0x41` | 0 bytes | |
| boolean false | `0x42` | 0 bytes | |
| boolean (value) | `0x56` | 1 byte | `0x00`=false, `0x01`=true |
| ubyte | `0x50` | 1 byte | unsigned 8-bit |
| ushort | `0x60` | 2 bytes | unsigned 16-bit |
| uint (4-byte) | `0x70` | 4 bytes | unsigned 32-bit |
| uint (1-byte small) | `0x52` | 1 byte | value 0–255 |
| uint (zero) | `0x43` | 0 bytes | value = 0 |
| ulong (8-byte) | `0x80` | 8 bytes | unsigned 64-bit |
| ulong (1-byte small) | `0x53` | 1 byte | value 0–255 |
| ulong (zero) | `0x44` | 0 bytes | value = 0 |
| byte | `0x51` | 1 byte | signed 8-bit |
| short | `0x61` | 2 bytes | signed 16-bit |
| int (4-byte) | `0x71` | 4 bytes | signed 32-bit |
| int (1-byte small) | `0x54` | 1 byte | value -128–127 |
| long (8-byte) | `0x81` | 8 bytes | signed 64-bit |
| long (1-byte small) | `0x55` | 1 byte | value -128–127 |
| float | `0x72` | 4 bytes | IEEE 754 |
| double | `0x82` | 8 bytes | IEEE 754 |
| decimal32 | `0x74` | 4 bytes | IEEE 754-2008 |
| decimal64 | `0x84` | 8 bytes | IEEE 754-2008 |
| decimal128 | `0x94` | 16 bytes | IEEE 754-2008 |
| char | `0x73` | 4 bytes | UTF-32BE Unicode code point |
| timestamp | `0x83` | 8 bytes | signed int64, milliseconds since Unix epoch |
| uuid | `0x98` | 16 bytes | RFC 4122 UUID bytes |
| binary (≤255 bytes) | `0xa0` | 1+N bytes | 1-byte length prefix |
| binary (>255 bytes) | `0xb0` | 4+N bytes | 4-byte length prefix |
| string (≤255 bytes) | `0xa1` | 1+N bytes | 1-byte length, UTF-8 |
| string (>255 bytes) | `0xb1` | 4+N bytes | 4-byte length, UTF-8 |
| symbol (≤255 bytes) | `0xa3` | 1+N bytes | 1-byte length, ASCII |
| symbol (>255 bytes) | `0xb3` | 4+N bytes | 4-byte length, ASCII |

### Compound type codes

| Type | Code | Format |
|---|---|---|
| list (≤255 total bytes) | `0xc0` | `[size:u8][count:u8][item*]` |
| list (>255 total bytes) | `0xd0` | `[size:u32][count:u32][item*]` |
| map (≤255 total bytes) | `0xc1` | `[size:u8][count:u8][key value key value …]` (count must be even) |
| map (>255 total bytes) | `0xd1` | `[size:u32][count:u32][key value …]` |
| array (≤255 bytes) | `0xe0` | `[size:u8][count:u8][constructor][item_data*]` — single constructor for all |
| array (>255 bytes) | `0xf0` | `[size:u32][count:u32][constructor][item_data*]` |

### Described types
A **described type** wraps any value with a descriptor that gives it semantic meaning.

```
0x00  <descriptor>  <value>

descriptor = any AMQP value (typically a ulong code or a symbol)
value      = any AMQP value (typically a list32 of fields)
```

All AMQP performatives are described types. Example — OPEN with descriptor `0x10`:
```
00          ← described-type marker
53 10       ← smallulong 0x10 = "open"
D0 ...      ← list32 of fields
```

### Encoding example: a short string "hello"
```
A1 05 68 65 6C 6C 6F
│   │  └──────────── "hello" in UTF-8
│   └─────────────── length = 5
└─────────────────── type code: string8-utf8
```

---

## 6. AMQP 1.0 — Performatives

> Spec: Part 2 §2.7 — https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html

All performatives are **described lists** where fields appear in positional order. Missing trailing fields are omitted (shorter list); missing non-trailing fields are encoded as `null` (`0x40`).

### Descriptor codes

| Performative | Descriptor (ulong) | Layer |
|---|---|---|
| open | `0x10` | connection |
| begin | `0x11` | session |
| attach | `0x12` | link |
| flow | `0x13` | link |
| transfer | `0x14` | link |
| disposition | `0x15` | link |
| detach | `0x16` | link |
| end | `0x17` | session |
| close | `0x18` | connection |
| sasl-mechanisms | `0x40` | SASL |
| sasl-init | `0x41` | SASL |
| sasl-challenge | `0x42` | SASL |
| sasl-response | `0x43` | SASL |
| sasl-outcome | `0x44` | SASL |

---

### OPEN (0x10) — connection layer

Sent immediately after protocol header exchange. Both peers send OPEN; negotiated value = `min(local, remote)` for numeric limits.

| # | Field | Type | Mandatory | Default | Notes |
|---|---|---|---|---|---|
| 1 | container-id | string | **Yes** | — | Unique ID for this container (e.g. node UUID) |
| 2 | hostname | string | No | null | Virtual host / SNI name |
| 3 | max-frame-size | uint | No | 4294967295 | Both peers use the min of the two |
| 4 | channel-max | ushort | No | 65535 | Both peers use the min |
| 5 | idle-time-out | uint | No | null | ms; peer must send a frame within this interval |
| 6 | outgoing-locales | symbol[] | No | null | Locales offered for outgoing text |
| 7 | incoming-locales | symbol[] | No | null | Locales acceptable for incoming text |
| 8 | offered-capabilities | symbol[] | No | null | Capabilities this peer supports |
| 9 | desired-capabilities | symbol[] | No | null | Capabilities this peer requires |
| 10 | properties | map | No | null | Application-defined key-value pairs |

**Heartbeat protocol:** if `idle-time-out` is set, the peer must receive *any* frame within that interval. Send an empty frame (SIZE=8, no body) as a keepalive.

---

### BEGIN (0x11) — session layer

Opens a new session on channel `N`. Sent on channel `N`; peer responds on its own chosen channel with `remote-channel = N`.

| # | Field | Type | Mandatory | Default | Notes |
|---|---|---|---|---|---|
| 1 | remote-channel | ushort | No | null | Set only on the response; the channel the initiator used |
| 2 | next-outgoing-id | uint | **Yes** | — | Transfer-id of the next TRANSFER this session will send |
| 3 | incoming-window | uint | **Yes** | — | Max outstanding incoming transfers |
| 4 | outgoing-window | uint | **Yes** | — | Max outstanding outgoing transfers |
| 5 | handle-max | uint | No | 4294967295 | Max link handle value |
| 6 | offered-capabilities | symbol[] | No | null | |
| 7 | desired-capabilities | symbol[] | No | null | |
| 8 | properties | map | No | null | |

---

### ATTACH (0x12) — link layer

Creates a link. Each peer sends ATTACH; the second ATTACH from the remote is the confirmation.

| # | Field | Type | Mandatory | Default | Notes |
|---|---|---|---|---|---|
| 1 | name | string | **Yes** | — | Link name; must be unique within the session |
| 2 | handle | uint | **Yes** | — | Local handle (0–handle-max); not global |
| 3 | role | boolean | **Yes** | — | `false`=sender, `true`=receiver |
| 4 | snd-settle-mode | ubyte | No | mixed(2) | 0=settled, 1=unsettled, 2=mixed |
| 5 | rcv-settle-mode | ubyte | No | first(0) | 0=first, 1=second |
| 6 | source | Source | No | null | Where messages originate (for receivers) |
| 7 | target | Target | No | null | Where messages go (for senders) |
| 8 | unsettled | map | No | null | Unsettled delivery map for link recovery |
| 9 | incomplete-unsettled | boolean | No | false | If unsettled map is incomplete |
| 10 | initial-delivery-count | uint | No | 0 | Required when role=sender; starting delivery count |
| 11 | max-message-size | ulong | No | null | 0 = no limit |
| 12 | offered-capabilities | symbol[] | No | null | |
| 13 | desired-capabilities | symbol[] | No | null | |
| 14 | properties | map | No | null | |

**Source** (described type `0x28`): `address`, `durable`, `expiry-policy`, `timeout`, `dynamic`, `dynamic-node-properties`, `distribution-mode`, `filter`, `default-outcome`, `outcomes`, `capabilities`

**Target** (described type `0x29`): `address`, `durable`, `expiry-policy`, `timeout`, `dynamic`, `dynamic-node-properties`, `capabilities`

**Address** is a string naming the node: `/queue/my-queue`, `/topic/events`, etc. The format is application-defined — we use `/kind/vhost/name`.

---

### FLOW (0x13) — session + link layer

Replenishes link credit (receiver → sender) and updates session windows. Can be sent without a handle to update only session-level state.

| # | Field | Type | Mandatory | Default | Notes |
|---|---|---|---|---|---|
| 1 | next-incoming-id | uint | No | null | Transfer-id receiver expects next |
| 2 | incoming-window | uint | **Yes** | — | Current incoming window size |
| 3 | next-outgoing-id | uint | **Yes** | — | Transfer-id sender will assign next |
| 4 | outgoing-window | uint | **Yes** | — | Current outgoing window size |
| 5 | handle | uint | No | null | Link handle; omit for session-only flow |
| 6 | delivery-count | uint | No | null | Sender's current delivery count |
| 7 | link-credit | uint | No | null | Number of additional transfers the sender may send |
| 8 | available | uint | No | null | Hint: messages available at sender's source |
| 9 | drain | boolean | No | false | If true: sender should advance delivery-count to use all credit |
| 10 | echo | boolean | No | false | Request a FLOW back from the peer |
| 11 | properties | map | No | null | |

**Credit equation:** sender may send up to `min(link-credit, outgoing-window)` more transfers.
When `link-credit` reaches 0 the sender must stop. The receiver sends more FLOW frames to replenish.

---

### TRANSFER (0x14) — link layer

Delivers a message. Message body follows the performative in the same frame (or continues in subsequent frames with `more=true`).

| # | Field | Type | Mandatory | Default | Notes |
|---|---|---|---|---|---|
| 1 | handle | uint | **Yes** | — | Link handle (must be an attached sender link) |
| 2 | delivery-id | uint | No | null | Required on first frame of a new delivery |
| 3 | delivery-tag | binary | No | null | Opaque; identifies delivery within the link |
| 4 | message-format | uint | No | 0 | 0 = standard AMQP message format |
| 5 | settled | boolean | No | false | If true: sender considers it settled at send time (at-most-once) |
| 6 | more | boolean | No | false | If true: more TRANSFER frames follow for this delivery |
| 7 | rcv-settle-mode | ubyte | No | null | Per-transfer override of the link's rcv-settle-mode |
| 8 | state | DeliveryState | No | null | Pre-existing delivery state (for resumed deliveries) |
| 9 | resume | boolean | No | false | Resuming a partially transferred delivery |
| 10 | aborted | boolean | No | false | Delivery aborted — discard all received data |
| 11 | batchable | boolean | No | false | Hint: disposition can be batched |

---

### DISPOSITION (0x15) — link layer

Settles one or more deliveries. Ranges from `first` to `last` (inclusive). Used for acknowledgment.

| # | Field | Type | Mandatory | Default | Notes |
|---|---|---|---|---|---|
| 1 | role | boolean | **Yes** | — | `true`=receiver disposing, `false`=sender disposing |
| 2 | first | uint | **Yes** | — | Lowest delivery-id in the range |
| 3 | last | uint | No | =first | Highest delivery-id in the range |
| 4 | settled | boolean | No | false | If true: all deliveries in range are now settled |
| 5 | state | DeliveryState | No | null | The outcome state (accepted, rejected, etc.) |
| 6 | batchable | boolean | No | false | Hint: sender may batch |

### Delivery States (described types)

| State | Descriptor | Meaning |
|---|---|---|
| accepted | `0x24` | Message processed successfully |
| rejected | `0x25` | Message rejected; fields: `error` |
| released | `0x26` | Message released back to source (re-enqueue) |
| modified | `0x27` | Re-enqueue with modifications; fields: `delivery-failed`, `undeliverable-here`, `message-annotations` |
| received | `0x23` | Partial receipt (used in TRANSFER resume) |

---

### DETACH (0x16) — link layer

Closes a link. Can carry an error. Both sides must send DETACH.

| # | Field | Type | Mandatory | Default | Notes |
|---|---|---|---|---|---|
| 1 | handle | uint | **Yes** | — | Local handle of the link to detach |
| 2 | closed | boolean | No | false | If true: link is being destroyed (not just suspended) |
| 3 | error | Error | No | null | If set: link is being detached due to an error |

---

### END (0x17) — session layer

Closes a session. Both sides must send END.

| # | Field | Type | Mandatory | Notes |
|---|---|---|---|---|
| 1 | error | Error | No | Error if session terminated abnormally |

---

### CLOSE (0x18) — connection layer

Closes the connection. Both sides must send CLOSE. After sending CLOSE, no more frames are expected.

| # | Field | Type | Mandatory | Notes |
|---|---|---|---|---|
| 1 | error | Error | No | Error if connection terminated abnormally |

### Error type (described type `0x1d`)
Fields: `condition` (symbol), `description` (string), `info` (map)

Standard condition symbols: `amqp:connection:forced`, `amqp:connection:framing-error`, `amqp:session:window-violation`, `amqp:link:stolen`, `amqp:link:transfer-limit-exceeded`, `amqp:not-found`, `amqp:unauthorized-access`, `amqp:resource-limit-exceeded`

---

## 7. AMQP 1.0 — Message Sections

> Spec: Part 3 §3.2 — https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-messaging-v1.0-os.html

A message is a sequence of optional sections sent as the payload of one or more TRANSFER frames. Sections appear in the order listed; a section may be omitted but the order must not change.

```
┌─────────────────────────────────────────────────────┐
│ 1. header              descriptor: 0x70  (optional) │
│ 2. delivery-annotations descriptor: 0x71 (optional) │
│ 3. message-annotations  descriptor: 0x72 (optional) │
│ 4. properties           descriptor: 0x73 (optional) │
│ 5. application-properties descriptor: 0x74(optional)│
│ 6. body (one of):                                   │
│    data            descriptor: 0x75  (one or more)  │
│    amqp-sequence   descriptor: 0x76  (one or more)  │
│    amqp-value      descriptor: 0x77  (exactly one)  │
│ 7. footer           descriptor: 0x78 (optional)     │
└─────────────────────────────────────────────────────┘
```

### §3.2.1 — header (0x70)

| Field | Type | Default | Notes |
|---|---|---|---|
| durable | boolean | false | Broker must persist if true |
| priority | ubyte | 4 | 0–9; higher = higher priority |
| ttl | uint | null | ms; message expired if exceeded |
| first-acquirer | boolean | false | True if message has never been acquired |
| delivery-count | uint | 0 | Incremented each time message is re-delivered |

### §3.2.2 — delivery-annotations (0x71)
Map of `{symbol|ulong → amqp-value}`. Hop-by-hop; modified or removed by intermediate nodes. Use for routing metadata that should not cross broker boundaries.

### §3.2.3 — message-annotations (0x72)
Map of `{symbol|ulong → amqp-value}`. Retained and forwarded to consumers. Use for broker-set metadata (e.g. enqueue timestamp, partition key, original queue name for DLQ messages).

### §3.2.4 — properties (0x73)

| Field | Type | Notes |
|---|---|---|
| message-id | MessageId | String, ulong, uuid, or binary |
| user-id | binary | Authenticated user-id; broker may verify |
| to | string | Destination address |
| subject | string | Application-defined subject |
| reply-to | string | Address to reply to |
| correlation-id | MessageId | Correlates reply to request |
| content-type | symbol | MIME type of body |
| content-encoding | symbol | MIME content-encoding |
| absolute-expiry-time | timestamp | Absolute expiry (ms since epoch) |
| creation-time | timestamp | Message creation time |
| group-id | string | Message group identifier |
| group-sequence | uint | Sequence within group |
| reply-to-group-id | string | Reply-to group |

### §3.2.5 — application-properties (0x74)
Map of `{string → scalar-amqp-value}`. The only map with string-only keys. This is the AMQP equivalent of HTTP headers — user-defined per-message metadata. Useful for routing, filtering, and tracing.

### §3.2.6 — body sections

**data (0x75):** Raw binary payload. Can appear multiple times (each is a separate chunk). This is by far the most common body type.

**amqp-sequence (0x76):** A list of AMQP values. Can appear multiple times. Useful for streaming data.

**amqp-value (0x77):** A single AMQP-typed value. Must appear exactly once. Useful for structured data without serialization.

### §3.2.7 — footer (0x78)
Map of `{symbol|ulong → amqp-value}`. Appears after the body. Used for checksums and digital signatures computed over the body. The broker must not modify the body after a footer is present.

---

## 8. AMQP 1.0 — Flow Control & Credit

> Spec: Part 2 §2.6 — https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html

AMQP 1.0 uses a **receiver-driven credit model**. The receiver tells the sender how many messages it can accept; the sender never sends more.

### Session-level windows
Both peers maintain a **transfer-id sequence number**. The window controls how many in-flight transfer-ids are allowed simultaneously:

```
Receiver can accept transfers with IDs in:
  [next-incoming-id, next-incoming-id + incoming-window)

Sender may only send within:
  [next-outgoing-id, next-outgoing-id + remote-incoming-window)
```

When the window is exhausted, the sender blocks and waits for a FLOW to advance the window.

### Link-level credit
Each link independently tracks credit:

```
sender may send:  min(link-credit, session-outgoing-window) more TRANSFERs

credit accounting:
  after each TRANSFER: link-credit decreases by 1, delivery-count increases by 1
  receiver sends FLOW with link-credit=N to grant N more transfers
```

### Drain
If a receiver sends `drain=true` in FLOW, the sender must advance its `delivery-count` to `delivery-count + link-credit` even if it has nothing to send. This zeroes out the remaining credit. The sender echoes a FLOW back to confirm. Useful for polling: "send everything you have and tell me you're done."

### Practical implementation
```
// Sender side:
while link_credit > 0 && session_window > 0 {
    let msg = next_message();
    send_transfer(msg);
    link_credit -= 1;
    session_window -= 1;
    delivery_count += 1;
}
// block here until FLOW arrives

// Receiver side (granting credit):
send_flow(FlowFrame {
    handle: Some(link_handle),
    link_credit: Some(PREFETCH_SIZE),
    delivery_count: Some(received_count),
    ..
});
```

---

## 9. AMQP 1.0 — Delivery & Settlement

> Spec: Part 2 §2.6.7–2.6.12

### Settlement modes (set at ATTACH time)

**Sender settle mode (snd-settle-mode):**
| Value | Name | Delivery guarantee | Notes |
|---|---|---|---|
| 0 | settled | At-most-once | Sender marks settled at send. No ack expected. |
| 1 | unsettled | At-least-once | Sender waits for receiver DISPOSITION before settling. |
| 2 | mixed | Per-message | Sender chooses per TRANSFER. Default. |

**Receiver settle mode (rcv-settle-mode):**
| Value | Name | Notes |
|---|---|---|
| 0 | first | Receiver settles immediately upon transfer. |
| 1 | second | Receiver sends DISPOSITION first, waits for sender DISPOSITION back. Enables exactly-once. |

### Exactly-once delivery
Requires: `snd-settle-mode=unsettled`, `rcv-settle-mode=second`.
```
Sender                          Receiver
  │──── TRANSFER (settled=false) ──▶│
  │                                 │  (processes message)
  │◀─── DISPOSITION (settled=false) │  receiver notifies outcome
  │──── DISPOSITION (settled=true) ─▶│  sender confirms settlement
  │                                 │  both sides now settled
```

### At-least-once delivery (common case)
Requires: `snd-settle-mode=unsettled`, `rcv-settle-mode=first`.
```
Sender                          Receiver
  │──── TRANSFER (settled=false) ──▶│
  │◀─── DISPOSITION (settled=true, state=accepted) │
  │    (sender can now discard message from store)  │
```

### At-most-once (fire and forget)
Requires: `snd-settle-mode=settled`.
```
Sender                          Receiver
  │──── TRANSFER (settled=true) ───▶│
  │    (sender doesn't keep the message)            │
```

### Link recovery (unsettled map)
On ATTACH, a peer may include an `unsettled` map of `{delivery-tag → delivery-state}` from a previous link. The remote peer can resume outstanding deliveries without re-sending. This enables durable sessions across reconnects.

---

## 10. AMQP 1.0 — Connection Lifecycle FSM

> Spec: Part 2 §2.4

```
                     TCP connect
                         │
                         ▼
                    ┌─────────┐
                    │  START  │
                    └────┬────┘
                         │  protocol header exchange
                         │  (+ SASL if needed)
                         ▼
                    ┌─────────┐
          ┌────────▶│  OPNING │ send OPEN
          │         └────┬────┘
          │              │  receive OPEN
          │              ▼
          │         ┌─────────┐
          │         │  OPEND  │◀────── normal operation
          │         └────┬────┘
          │              │  either peer sends CLOSE
          │              ▼
          │         ┌─────────┐
          │         │  CLSNG  │ wait for remote CLOSE
          │         └────┬────┘
          │              │  both CLOSEs exchanged
          │              ▼
          └────────▶┌─────────┐
                    │  CLOSE  │ TCP close
                    └─────────┘

Session FSM (per channel):
  UNMAPPED → BEGIN sent → BEGINW (waiting remote BEGIN) → MAPPED (open) → END sent → DISCARDING → UNMAPPED

Link FSM (per handle):
  DETACHED → ATTACH sent → HALF-ATTACHED → ATTACHED → DETACH sent → DETACHED
```

---

## 11. AMQP 0-9-1 — Connection Model

> Spec: https://www.rabbitmq.com/resources/specs/amqp0-9-1.pdf — §2
> Conceptual guide: https://www.rabbitmq.com/tutorials/amqp-concepts

AMQP 0-9-1 is a **broker-centric** protocol. The broker defines topology:

```
┌────────────────────────────────────────────────────────────────┐
│  BROKER                                                        │
│                                                                │
│  ┌──────────┐    binding     ┌──────────┐                      │
│  │ Exchange │──routing-key──▶│  Queue   │──▶ consumer          │
│  └──────────┘                └──────────┘                      │
│       ▲                                                        │
│       │ publish(exchange, routing-key, message)                │
└───────┼────────────────────────────────────────────────────────┘
        │
     Client (Publisher)

Client connection:
  TCP → AMQP connection → N channels (each a lightweight virtual connection)
  All AMQP 0-9-1 operations happen on channels.
```

**Virtual hosts (vhosts):** namespaces within one broker. Selected at `connection.open`. Queues and exchanges in different vhosts are isolated.

---

## 12. AMQP 0-9-1 — Frame Wire Format

> Spec: §2.3

All values are **big-endian**. Every frame ends with frame-end = `0xCE`.

```
 Byte  0       1–2        3–6         7..N-1       N
┌──────┬────────────┬──────────────┬─────────────┬──────┐
│ TYPE │  CHANNEL   │  PAYLOAD-LEN │   PAYLOAD   │ 0xCE │
│  1B  │    2B      │     4B       │  (variable) │  1B  │
└──────┴────────────┴──────────────┴─────────────┴──────┘
```

### Frame types

| Type byte | Name | Channel |
|---|---|---|
| `0x01` | Method frame | 0 = connection class, N = channel class |
| `0x02` | Content header frame | same channel as preceding method |
| `0x03` | Content body frame | same channel as preceding method |
| `0x08` | Heartbeat frame | always 0 |

### Method frame payload
```
[class-id: u16][method-id: u16][arguments: encoded-fields...]
```

### Content header frame payload
```
[class-id: u16][weight: u16 = 0][body-size: u64][property-flags: u16+][properties...]
```
`property-flags` is a bitfield indicating which properties follow. Each flag bit corresponds to a property; the leftmost bit is the first property. If bit 0 of the flags is set, another 16-bit flags word follows (chaining).

### Content body frame payload
Raw message bytes. Split across multiple body frames if `body-size > max-frame-size - 8`.

### Heartbeat frame
```
08 00 00 00 00 00 00 CE   ← type=heartbeat, channel=0, size=0, end
```

### Protocol header (connection start)
```
'A' 'M' 'Q' 'P' 0x00 0x09 0x01 0x00
 41  4D  51  50   00   09   01   00

proto = 0, major = 9, minor = 1, revision = 0
```

---

## 13. AMQP 0-9-1 — Classes & Methods

> Full reference: https://www.rabbitmq.com/amqp-0-9-1-reference

### Class 10: connection

| Method | Direction | Key fields |
|---|---|---|
| start | S→C | version-major, version-minor, server-properties, mechanisms, locales |
| start-ok | C→S | client-properties, mechanism, response (SASL payload), locale |
| tune | S→C | channel-max, frame-max, heartbeat (in seconds) |
| tune-ok | C→S | channel-max, frame-max, heartbeat |
| open | C→S | virtual-host |
| open-ok | S→C | (no significant fields) |
| close | either | reply-code, reply-text, class-id, method-id |
| close-ok | either | (no fields) |

### Class 20: channel

| Method | Direction | Key fields |
|---|---|---|
| open | C→S | (no significant fields) |
| open-ok | S→C | (no significant fields) |
| flow | either | active (boolean: pause/resume) |
| flow-ok | either | active |
| close | either | reply-code, reply-text, class-id, method-id |
| close-ok | either | (no fields) |

### Class 40: exchange

| Method | Direction | Key fields |
|---|---|---|
| declare | C→S | exchange (name), type, passive, durable, auto-delete, internal, no-wait, arguments |
| declare-ok | S→C | (no fields) |
| delete | C→S | exchange, if-unused, no-wait |
| delete-ok | S→C | (no fields) |
| bind | C→S | destination, source, routing-key, no-wait, arguments |
| bind-ok | S→C | (no fields) |
| unbind | C→S | destination, source, routing-key, no-wait, arguments |
| unbind-ok | S→C | (no fields) |

Exchange types: `direct`, `fanout`, `topic`, `headers` (see §14).

### Class 50: queue

| Method | Direction | Key fields |
|---|---|---|
| declare | C→S | queue (name), passive, durable, exclusive, auto-delete, no-wait, arguments |
| declare-ok | S→C | queue, message-count, consumer-count |
| bind | C→S | queue, exchange, routing-key, no-wait, arguments |
| bind-ok | S→C | (no fields) |
| unbind | C→S | queue, exchange, routing-key, arguments |
| unbind-ok | S→C | (no fields) |
| purge | C→S | queue, no-wait |
| purge-ok | S→C | message-count |
| delete | C→S | queue, if-unused, if-empty, no-wait |
| delete-ok | S→C | message-count |

### Class 60: basic

| Method | Direction | Key fields |
|---|---|---|
| qos | C→S | prefetch-size, prefetch-count, global |
| qos-ok | S→C | (no fields) |
| consume | C→S | queue, consumer-tag, no-local, no-ack, exclusive, no-wait, arguments |
| consume-ok | S→C | consumer-tag |
| cancel | C→S | consumer-tag, no-wait |
| cancel-ok | S→C | consumer-tag |
| publish | C→S | exchange, routing-key, mandatory, immediate — **then content header + body frames** |
| return | S→C | reply-code, reply-text, exchange, routing-key — **then content** |
| deliver | S→C | consumer-tag, delivery-tag, redelivered, exchange, routing-key — **then content** |
| get | C→S | queue, no-ack |
| get-ok | S→C | delivery-tag, redelivered, exchange, routing-key, message-count — **then content** |
| get-empty | S→C | (no fields) |
| ack | C→S | delivery-tag, multiple |
| nack | C→S | delivery-tag, multiple, requeue |
| reject | C→S | delivery-tag, requeue |
| recover-async | C→S | requeue |
| recover | C→S | requeue |
| recover-ok | S→C | (no fields) |

### Class 90: tx (transactions)

| Method | Direction | Notes |
|---|---|---|
| select | C→S | Begin a transaction |
| select-ok | S→C | |
| commit | C→S | Commit all publishes/acks in current tx |
| commit-ok | S→C | |
| rollback | C→S | Roll back current tx |
| rollback-ok | S→C | |

### Basic message properties (content header)

| Property | Type | Flag bit | Notes |
|---|---|---|---|
| content-type | shortstr | 15 | MIME type |
| content-encoding | shortstr | 14 | MIME encoding |
| headers | table | 13 | User-defined key-value (equiv to application-properties) |
| delivery-mode | octet | 12 | 1=transient, 2=persistent |
| priority | octet | 11 | 0–9 |
| correlation-id | shortstr | 10 | |
| reply-to | shortstr | 9 | |
| expiration | shortstr | 8 | ms as string |
| message-id | shortstr | 7 | |
| timestamp | longlong | 6 | Unix timestamp seconds |
| type | shortstr | 5 | Application-defined message type |
| user-id | shortstr | 4 | Publishing user |
| app-id | shortstr | 3 | Application ID |
| cluster-id | shortstr | 2 | (deprecated) |

---

## 14. AMQP 0-9-1 — Exchange Types

> Guide: https://www.rabbitmq.com/tutorials/amqp-concepts#exchange-types

### direct
Route to queues where `binding-key == routing-key` (exact match).
- Default exchange: name=`""`, every queue bound with its own name as key.
- Use case: point-to-point queuing.

```
publish(exchange="", routing-key="my-queue") → delivered to queue "my-queue"
```

### fanout
Route to **all** bound queues regardless of routing key.
- Use case: broadcast (pub/sub without filtering).
- Binding key is ignored.

### topic
Route based on wildcard pattern matching on routing-key (dot-separated words).
- `*` matches exactly one word.
- `#` matches zero or more words.
- `routing-key = "stock.nyse.ibm"` matches patterns `"stock.#"`, `"*.nyse.*"`, `"#"`.
- Use case: filtered pub/sub by category.

```
binding "logs.#"     matches: logs.error, logs.info.payment
binding "logs.*"     matches: logs.error  (not logs.info.payment)
binding "#"          matches: everything
```

### headers
Route based on message header table values, not routing-key.
- Binding arguments include `x-match`: `all` (AND) or `any` (OR).
- Use case: complex multi-criteria routing.

```
binding args: {x-match: all, format: pdf, type: report}
→ only routes if message headers have BOTH format=pdf AND type=report
```

---

## 15. 0-9-1 → 1.0 Compat Mapping

When implementing the AMQP 0-9-1 compat layer in `crownless-proto`, translate as follows:

| AMQP 0-9-1 Concept | AMQP 1.0 / Crownless Internal Equivalent |
|---|---|
| `connection` (class 10) | AMQP 1.0 Connection (OPEN/CLOSE) |
| `channel N` | Session on channel N (BEGIN/END) |
| `exchange.declare` | Create a routing node in `NodeKind::Exchange` |
| `queue.declare` | Create a `NodeKind::Queue` |
| `queue.bind` | Create a binding rule: `(exchange, routing-key) → queue` |
| `basic.publish(exch, key)` | TRANSFER to exchange node; broker routes to queue |
| `basic.consume` | ATTACH receiver link on `NodeAddress{Queue, name}` |
| `basic.ack(tag)` | DISPOSITION {settled=true, state=accepted, first=tag, last=tag} |
| `basic.nack(tag, requeue=true)` | DISPOSITION {state=released} |
| `basic.nack(tag, requeue=false)` | DISPOSITION {state=rejected} |
| `basic.qos(prefetch-count=N)` | FLOW {link-credit=N} |
| `basic.deliver` | TRANSFER from queue node to consumer link |
| `tx.select / commit / rollback` | AMQP 1.0 Transactions (coordinator, discharge) |
| `channel.flow(active=false)` | FLOW {link-credit=0} (suspend credit) |

**Protocol translation approach:**
1. Accept 0-9-1 connections on a separate port (5672 default; 1.0 also on 5672 distinguished by protocol header byte 4).
2. Translate each 0-9-1 method into an internal broker operation.
3. The internal broker always operates in AMQP 1.0 semantics — 0-9-1 is only a wire translation layer.

---

## 16. Rust Implementation Notes

### Crate: `crownless-proto`

**Codec architecture** — use `tokio_util::codec::{Decoder, Encoder}`:

```rust
// Frame decoder: reads SIZE first (4 bytes), then reads the rest
// This avoids buffering incomplete frames

struct AmqpFrameCodec;

impl Decoder for AmqpFrameCodec {
    type Item = Frame;
    type Error = ProtocolError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>> {
        if src.len() < 8 { return Ok(None); } // not enough for header
        let size = u32::from_be_bytes(src[0..4].try_into().unwrap()) as usize;
        if src.len() < size { return Ok(None); } // not enough for full frame
        let frame_bytes = src.split_to(size);
        Ok(Some(parse_frame(frame_bytes.freeze())?))
    }
}
```

**Zero-copy decoding:** use `bytes::Bytes::slice()` to take sub-slices of the incoming buffer without copying. Only copy when building a `Message` that will outlive the read buffer.

**Type system decoder — match on constructor byte:**
```rust
fn decode_value(buf: &mut Bytes) -> Result<AmqpValue> {
    let constructor = buf.get_u8();
    match constructor {
        0x40 => Ok(AmqpValue::Null),
        0x41 => Ok(AmqpValue::Boolean(true)),
        0x42 => Ok(AmqpValue::Boolean(false)),
        0x50 => Ok(AmqpValue::Ubyte(buf.get_u8())),
        0x60 => Ok(AmqpValue::Ushort(buf.get_u16())),
        0x70 => Ok(AmqpValue::Uint(buf.get_u32())),
        0x52 => Ok(AmqpValue::Uint(buf.get_u8() as u32)),   // small uint
        0x43 => Ok(AmqpValue::Uint(0)),                     // uint zero
        0x80 => Ok(AmqpValue::Ulong(buf.get_u64())),
        0x53 => Ok(AmqpValue::Ulong(buf.get_u8() as u64)),  // small ulong
        0x44 => Ok(AmqpValue::Ulong(0)),                    // ulong zero
        0xa1 => {
            let len = buf.get_u8() as usize;
            let bytes = buf.split_to(len);
            let s = simdutf8::basic::from_utf8(&bytes)?;    // SIMD UTF-8 validation
            Ok(AmqpValue::String(s.to_owned()))
        }
        // ... etc
        0x00 => decode_described(buf),   // described type
        code  => Err(ProtocolError::UnknownTypeCode(code)),
    }
}
```

**Described type decoder:**
```rust
fn decode_described(buf: &mut Bytes) -> Result<AmqpValue> {
    let descriptor = decode_value(buf)?;
    let value = decode_value(buf)?;
    Ok(AmqpValue::Described(Box::new(descriptor), Box::new(value)))
}

fn decode_performative(buf: &mut Bytes) -> Result<Performative> {
    // expect: 0x00 <ulong descriptor> <list fields>
    let AmqpValue::Described(desc, body) = decode_described(buf)? else { bail!() };
    let code = as_ulong(desc)?;
    let fields = as_list(body)?;
    match code {
        0x10 => decode_open(fields),
        0x11 => decode_begin(fields),
        // ...
    }
}
```

**Positional field decoding** — fields are nullable by position:
```rust
fn decode_open(mut fields: Vec<AmqpValue>) -> Result<Performative> {
    let container_id = take_string(&mut fields, 0)?.ok_or(Error::MandatoryField("container-id"))?;
    let hostname      = take_string(&mut fields, 1)?;
    let max_frame     = take_uint(&mut fields, 2)?.unwrap_or(u32::MAX);
    // ...
    Ok(Performative::Open { container_id, hostname, max_frame_size: max_frame, .. })
}
```

**AMQP 0-9-1 decoder** — entirely separate path, identified by protocol header byte 4 = `0x09`:
```rust
fn identify_protocol(header: &[u8; 8]) -> Protocol {
    match header {
        [b'A', b'M', b'Q', b'P', 0x00, 0x01, 0x00, 0x00] => Protocol::Amqp10,
        [b'A', b'M', b'Q', b'P', 0x00, 0x09, 0x01, 0x00] => Protocol::Amqp091,
        [b'A', b'M', b'Q', b'P', 0x02, 0x01, 0x00, 0x00] => Protocol::Tls,
        [b'A', b'M', b'Q', b'P', 0x03, 0x01, 0x00, 0x00] => Protocol::Sasl,
        _ => Protocol::Unknown,
    }
}
```

### Key crates

| Purpose | Crate | Notes |
|---|---|---|
| Byte buffer | `bytes` | `Bytes` for zero-copy, `BytesMut` for decode scratch |
| Codec framing | `tokio-util` | `FramedRead`/`FramedWrite` wraps codec |
| SIMD UTF-8 | `simdutf8` | validate string fields without scalar loop |
| Property testing | `proptest` | fuzz encode→decode round trips |
| Conformance | `lapin` (Rust AMQP 0-9-1 client) | use as a test client against your broker |
| Conformance | `fe2o3-amqp` (Rust AMQP 1.0 client) | use as a test client against your broker |

### Testing strategy

1. **Round-trip tests:** encode a performative → decode it → assert fields match. Cover every performative.
2. **Fuzz tests:** `proptest` generates random bytes → decoder must never panic (only return `Err`).
3. **Conformance tests:** spin up `crownless-server`, connect with `lapin` (0-9-1) and `fe2o3-amqp` (1.0), verify publish→consume.
4. **Regression tests against RabbitMQ:** for 0-9-1, capture real RabbitMQ wire traffic with Wireshark and replay against crownless decoder.

