# Minymaton Operator Deployment Guide

This document describes how to install `minymaton-server` and its helpers,
deploy a shared server, and monitor its storage.

## Deployment Topologies

`minymaton-server` binds only to a loopback address (`--listen 127.0.0.1:PORT`). Remote workstations and external HTTPS clients reach a loopback listener either through an SSH local port forward or through an authenticated reverse proxy on the same host.

```mermaid
%%{init: {"flowchart": {"wrappingWidth": 420}}}%%
flowchart LR
    subgraph workstations["Workstations (SSH loopback forwarding)"]
        windows["Windows workstation<br/>127.0.0.1:18990 -&gt; ssh -&gt; server host<br/>%USERPROFILE%\.local\bin\minymaton-wait.exe"]
        unix["Linux or macOS workstation<br/>127.0.0.1:18990 -&gt; ssh -&gt; server host<br/>~/.local/bin/minymaton-wait"]
    end

    subgraph host["Server host (Linux)"]
        srv["minymaton-server --listen 127.0.0.1:18990"]
        db[("SQLite WAL database<br/>~/.local/share/minymaton/minymaton.sqlite3")]
        chk["minymaton-storage-check.{service,timer}<br/>1-minute capacity check (&lt; 10% free alerts)"]
        proxy["Optional HTTPS reverse proxy<br/>https://mcp.example.com/minymaton/mcp<br/>--bearer-token-file"]
        proxy --> srv
        srv --> db
        chk -.-> db
    end

    windows ==>|"SSH -L 127.0.0.1:18990:127.0.0.1:18990"| srv
    unix ==>|"SSH -L 127.0.0.1:18990:127.0.0.1:18990"| srv
```

### 1. Shared loopback server

Run one `minymaton-server` per queue, for example as a systemd user service:

- **Loopback listener:** `127.0.0.1:18990` (`/mcp` and `/mcp/agent/<name>`).
- **Durable SQLite WAL database:** for example `~/.local/share/minymaton/minymaton.sqlite3`, kept across binary upgrades.
- **Filesystem capacity monitoring:** `deploy/minymaton-storage-check.service` and `deploy/minymaton-storage-check.timer` check the database's filesystem every minute and post low-space (`< 10%` free) and recovery transitions to the webhook in `~/.config/minymaton/webhook` (mode `0600`), persisting state in `~/.local/state/minymaton/storage.json`.
- **Workstations:** forward a local port to the server's loopback listener, for example `ssh -N -L 127.0.0.1:18990:127.0.0.1:18990 server-host`, and install the `minymaton-wait` helper matching the workstation's target.

### 2. HTTPS behind a reverse proxy

To serve clients that cannot use SSH, run a reverse proxy on the server host that terminates TLS and forwards to the loopback listener:

- **Endpoint:** for example `https://mcp.example.com/minymaton/mcp` (and `/minymaton/mcp/agent/<name>`).
- **Authentication:** start the server with `--bearer-token-file` (only SHA-256 token digests are kept in memory).
- **Long polls:** a parked `receive` holds its request open until a commit arrives, so the proxy and anything in front of it must not cut idle requests short.

#### Let clients sign in with GitHub

Add `--oauth-config /etc/minymaton/oauth.toml` alongside `--bearer-token-file`.
Register a GitHub OAuth App with callback
`https://mcp.example.com/oauth/callback`, put its secret in a file readable only
by the server account, and replace the example app ID and numeric GitHub user
ID below. `owner` must already be enrolled in the bearer-token file.

```toml
issuer = "https://mcp.example.com"
resource = "https://mcp.example.com/minymaton/mcp"
grant_db = "/var/lib/minymaton/oauth-grants.sqlite3"

[github]
client_id = "YOUR_GITHUB_OAUTH_APP_ID"
client_secret_file = "/etc/minymaton/github-client-secret"
authorize_url = "https://github.com/login/oauth/authorize"
token_url = "https://github.com/login/oauth/access_token"
user_url = "https://api.github.com/user"

[[subject]]
github_id = 12345
caller = "owner"

[[client]]
client_id = "minymaton-local"
redirect_uris = ["http://127.0.0.1:8765/callback"]
```

The pre-registered public client can use `minymaton-local` without a client
secret, with that exact callback URI, S256 PKCE and the configured `resource`.
Clients can also register at `/oauth/register`; registration never enrolls a
caller. GitHub login maps to the existing caller, preserving private-stream
membership and channel restrictions. Unmapped GitHub users cannot obtain tokens.

Forward `/oauth/*` and both discovery paths
`/.well-known/oauth-protected-resource` and
`/.well-known/oauth-protected-resource/minymaton/mcp`, plus
`/.well-known/oauth-authorization-server`, to the same server without changing
those paths. The configured issuer is an origin, not a path prefix; metadata
and redirects do not use incoming Host or Forwarded headers. OAuth-enabled
servers also accept `/minymaton/mcp` and `/minymaton/mcp/agent/<name>` directly.

Access tokens last five minutes; refresh tokens rotate on use and last thirty
days. Keep the grant database separate from the queue and preserve it across
restarts; an existing foreign database or queue-file alias is refused. On Unix,
`SIGHUP` reloads subject bindings and cancels existing OAuth sessions; removing
a binding also refuses its access and refresh tokens. Changing `grant_db`
requires a restart. Without `--oauth-config`, existing bearer authentication
and routes are unchanged.

### 3. Hosted isolated channels ("Try it" / multi-tenant)

A single `minymaton-server` instance can host isolated private channels alongside or instead of unscoped team callers:

- **Channel-bound token lines:** add a third tab-separated column in `--bearer-token-file` (`CALLER<TAB>TOKEN<TAB>CHANNEL`). Multiple callers may share the same `CHANNEL` (for example `alice-claude` and `alice-codex` bound to `trial-7f3a`), while callers on different channels cannot see or address each other's streams.
- **Enrollment activation and hot reload:** before starting (or when rotating enrollment offline), run `minymaton-server --activate-enrollment /path/to/tokens.conf [--expected-enrollment-digest <prev_hex>] --db /path/to/minymaton.sqlite3`. On a running Unix SQLite server, update `tokens.conf` and send `SIGHUP` (`systemctl reload` or `kill -HUP <pid>`) to provision newly added channels and immediately cancel in-flight requests and MCP sessions for removed or rotated tokens.
- **Per-channel and per-principal caps:** bound storage and concurrency with `--max-retained-events-per-channel` (default `1024`), `--max-subscriptions-per-channel` (default `16`), `--max-bound-channels` (default `256`), `--max-enrolled-tokens` (default `1024`), `--max-sessions-per-principal` (default `16`), and `--max-concurrent-requests-per-principal` (default `16`).
- **Retiring expired channels:** remove the channel's token lines from `tokens.conf`, reload the server (`SIGHUP`), and run `minymaton-server --retire-channel <channel> --db /path/to/minymaton.sqlite3` to delete the channel's stream, events, batches, subscriptions, and idempotency records.
- **Self-serve "Try it" portal (`deploy/try_portal.py`):** `deploy/minymaton-try.service` and `deploy/minymaton-try-portal.service` run a dedicated sandboxed `minymaton-server` instance (`127.0.0.1:18992`) alongside the zero-dependency Python 3.12 minting portal and 24-hour TTL reaper (`127.0.0.1:18993`, exposed at `https://cp.scritty.dev/minymaton-try/`).
- **Trial helper downloads:** the portal serves an explicit allowlist from `--helpers-dir` (default `/opt/minymaton-private/helpers`) at `/helpers/<filename>`. Supply all six native `minymaton-wait-<target>` executables (Windows names end in `.exe`), `minymaton-wait.py`, `LICENSE`, `source.tar.gz`, and `SHA256SUMS`. The `Native trial helpers` workflow compiles and smoke-tests the published crate on all six native OS/architecture combinations using `tools/build_waiter.py`; stage the portable helper and corresponding public source alongside those artifacts. Downloads are public, read-only, and separate from private lease/token state.

### 4. Install the public server and helpers

The public `AGPL-3.0-only` SQLite packages are published on
[crates.io](https://crates.io/crates/minymaton), with source and build
instructions in [immutlex-dev/minymaton](https://github.com/immutlex-dev/minymaton).
Install the server, waiter and storage checker together:

```sh
cargo install --locked --version 0.1.6 minymaton-server
```

This compiles for the host OS and architecture; see the root README for native
build prerequisites. `cargo install minymaton` installs only the server under
the shorter command name. The portable waiter remains available as
[`tools/minymaton-wait.py`](../tools/minymaton-wait.py) in source.

The [trial portal](https://cp.scritty.dev/minymaton-try/#helpers) distributes
client waiters only; the old standalone server download site remains retired.
Operators distributing their
own qualified binaries can still use `tools/stage_helpers.py` to assemble a
local bundle with corresponding source, license and checksums.

### 5. Zero-NSG Azure Container Apps deployment (`deploy/azure`)

[`deploy/azure/`](./azure/README.md) provides a portable `uv` + Python + OpenTofu (`hashicorp/azurerm = 5.3.0` + `Azure/azapi ~> 2.0`) controller that deploys `minymaton-server` on **Azure Container Apps** (external Workload Profile `Consumption`, `0.25 vCPU` / `0.5 GiB`, single active replica) with **zero NSG resources**, Private Endpoint Azure Blob Storage (`public_network_access_enabled = false`, `shared_access_key_enabled = false`, Managed Identity RBAC) backing continuous **Litestream** SQLite WAL replication, and Microsoft-managed HTTPS `:443` TLS + `25s` SSE `: keepalive` heartbeats so parked `receive(wait=true)` / `minymaton-wait` callers stay open past ACA's `240s` idle connection timeout.

## Storage Architecture

Minymaton separates its MCP queue coordinator (`Queue` + `Signals` in `minymaton-core`) from durable storage through the `QueueStore` and `QueueReader` traits:

- **Bundled backend:** `Queue::open` runs a single-node `minymaton-server` over a local SQLite WAL database (`synchronous=FULL`, `busy_timeout=0`, one writer connection plus a concurrent read-only `Reader`), in `crates/minymaton-core/src/store.rs`.
- **Other backends:** `Queue::with_backend` accepts any implementation of `QueueStore` and `QueueReader`. `Signals` wake receives parked in the same process; a backend shared by several server processes must also raise them from the other processes' commits.
