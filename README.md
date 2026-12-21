# PgControl

PgControl is a minimal PostgreSQL high-availability controller written in Go. It is an educational prototype built to understand the failover, quorum, and fencing mechanics described in Zalando's Patroni: [[A template for PostgreSQL High Availability]](https://github.com/zalando/patroni).

## How It Works

A setup like Patroni has two jobs. Something has to decide which node is the primary, and something has to send clients there when that answer changes.

PgControl is those two jobs, running on one machine:

1. **pg-agent**: One process per Postgres node. It bootstraps the data directory, watches the other ports, and either promotes itself or rewinds onto whoever won.
2. **pg-proxy**: One process in front of the cluster. It speaks just enough of the Postgres wire protocol to accept a client, forward traffic to the current primary, and send the in-flight query again after a failover.
3. **monitor**: The only package that runs SQL. Both the agents and the proxy ask it the same questions: are you in recovery, what LSN are you at, what timeline is that, and is the WAL receiver still streaming?

What the pieces actually do:

- Cold start is intentionally dumb. Peers are just local ports (`5432,5433,5434`). If nobody is a primary yet, the lowest port runs `initdb` and becomes the first primary. The others refuse to boot until that node is up, then clone themselves with `pg_basebackup` and a physical replication slot. `wal_log_hints` is turned on at init so a later `pg_rewind` has the hints it needs.
- If a node already has data and it used to be a primary, the agent runs `pg_rewind` against the current primary and writes `standby.signal` back. If rewind fails, the data directory stays where it is. `--force-reclone` is the explicit opt-in that archives that directory and clones again.
- Each agent polls the others once a second through `monitor`. A standby counts WAL-receiver disconnects. After 5 seconds it runs an election: a majority of peers have to be reachable, and the winner is the replica with the highest replay LSN (lower port breaks a tie). The winner calls `pg_ctl promote`. The losers wait until that node is out of recovery, stop, rewind onto it, and start streaming again.
- The primary runs a dead-man switch, but only after it has seen a healthy majority at least once. If it then loses quorum for 5 seconds, it stops Postgres immediately so a partitioned primary stops taking writes.
- `pg-proxy` listens on `:6432`. Startup is real enough for local `trust` auth: it reads the startup packet, answers `N` to an SSL request, and forwards until `ReadyForQuery`. Every second it asks each peer who the primary is. If two nodes both claim to be primary, it keeps the one on the higher timeline. If the backend dies mid-query, the proxy holds that one client message, waits up to 15 seconds for a new primary, opens a new backend session with the original startup packet, and writes the message again.

## Engineering Insights & Tradeoffs

- **Lowest port is only for an empty cluster**: Promoting "whoever has the smallest port" on every failure would be easier, and it would also be wrong. A stale replica can have a lower port and an older LSN. Port number is the bootstrap tie-break and the equal-LSN tie-break. The thing that actually wins a failover is replay position, because that is the copy with the most WAL applied.
- **Quorum is a poll, not a lock**: Each replica counts who it can reach and compares LSNs on its own. On localhost they usually see the same thing and elect one winner. There is no term and no distributed lock, so two agents that disagree for a moment can both decide they won. The proxy's later "highest timeline" choice is the backstop for clients, not a real consensus round.
- **The primary fences itself**: Failover is unsafe if the old primary is still accepting writes. Once the cluster has formed, 5 seconds without a majority makes the primary run `pg_ctl stop -m immediate`. It does not rejoin by itself after that. Fencing here means "stop writing", not "automatically become a standby".
- **The proxy does not know SQL**: I am not parsing statements. A client message is bytes with a type tag, forwarded until the backend sends `ReadyForQuery` (`Z`). That is enough for a simple query. Extended protocol, pipelining, and `COPY` do not end on the first message, so they fall outside what this proxy can safely bracket. Same reason MiniNeki stays away from a full SQL parser: the edge cases show up immediately, and the interesting part of this project is the failover, not the grammar.
- **Replay can run a committed statement twice**: The proxy keeps the query so a crash during failover is not just a dropped connection. If Postgres committed and died before it could send `Z`, the new primary runs that statement again. Reads survive that. A non-idempotent insert does not. There is also no transaction memory across the new session, so an open transaction is not reconstructed, the next message just starts on a fresh connection.
- **Replication is asynchronous**: The election uses replay LSN, so a commit that never reached a replica is gone after promotion. Slots keep WAL from being recycled out from under a standby, but they are not synchronous commit.

## Comparison to Industry Tools

| Feature | PgControl | Patroni |
| :--- | :--- | :--- |
| **Who is primary** | Local poll: majority reachable, highest replay LSN | Leader key in etcd, Consul, or ZooKeeper |
| **How clients arrive** | Built-in wire proxy on `:6432` | External pooler or load balancer |
| **Membership** | Comma-separated ports on `127.0.0.1` | DCS members across hosts |
| **Fence** | Primary stops itself after 5s without quorum | Leader TTL, often with a watchdog |
| **Footprint** | Two Go binaries plus local `pg_ctl` | Patroni plus a DCS |

## Requirements

- Go 1.26+
- PostgreSQL client tools on `PATH`: `initdb`, `pg_ctl`, `pg_basebackup`, `pg_rewind`, `pg_isready`
- `psql` if you want to poke the proxy

## Setup

Start the three agents in separate terminals. `5432` is the lowest port, so it bootstraps the first primary. `5433` and `5434` wait, then clone.

```bash
go run ./cmd/pg-agent -port 5432 -peers 5432,5433,5434
go run ./cmd/pg-agent -port 5433 -peers 5432,5433,5434
go run ./cmd/pg-agent -port 5434 -peers 5432,5433,5434
```

Data directories land in `./tmp/node_<port>`.

Start the proxy:

```bash
go run ./cmd/pg-proxy -port 6432 -peers 5432,5433,5434
```

The proxy log should settle on port `5432` as the primary.

## Usage

### 1. Talk to the cluster through the proxy

`psql` connects to `6432`, not to a Postgres port. The proxy completes the startup handshake against the current primary and then forwards queries.

```bash
psql "postgres://postgres@127.0.0.1:6432/postgres" -c "SELECT inet_server_port();"
```

Response:

```text
 inet_server_port
------------------
             5432
(1 row)
```

### 2. Fail the primary

Stop the agent on `5432` (Ctrl+C). It shuts Postgres down. The standbys see the WAL receiver drop. After 5 seconds the one with the furthest replay LSN promotes, and the other rewinds onto it.

The proxy log moves to the new primary:

```text
[Topology] Active PRIMARY is now port 5433 (Timeline 2)
```

A query that was in flight when the backend died is written again once that new session is up:

```text
[Proxy] Reconnected to new primary 5433! Replaying buffered query...
```

Run the same `inet_server_port()` query again and the port should be the node that won, not `5432`.

### 3. Bring the old primary back as a standby

Start `5432` again with the same flags. Discovery sees the existing primary, `pg_rewind` runs because this directory used to be a primary, and the node comes up as a replica. If rewind cannot proceed and you would rather archive the directory than keep debugging WAL, rerun that agent with `--force-reclone`.
