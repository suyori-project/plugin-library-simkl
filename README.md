# Suyori Simkl Library Sync Plugin

> **Status:** Pre-alpha plugin — paused pending Milestone 1. Verified against loopback mocks only; episode history pushes (`/sync/history`), delta deletions, and rating removal are not yet implemented. See [issue #1](https://github.com/suyori-project/plugin-library-simkl/issues/1) and the [Suyori Roadmap](https://github.com/orgs/suyori-project/projects/1).

Official Simkl library synchronization plugin for [Suyori](https://github.com/suyori-project), licensed under `AGPL-3.0-or-later`.

`suyori-plugin-library-simkl` bridges Simkl's REST API and OAuth 2.0 linking flow to Suyori's `LibraryPluginService` ConnectRPC contract across all three media domains (`Anime`, `Show`, and `Movie`).

## Capabilities

- **Strict 3-Domain Separation**: Uses dedicated `/sync/all-items/anime`, `/sync/all-items/shows`, and `/sync/all-items/movies` endpoints and domain-scoped activity watermarks from `/sync/activities`.
- **Capability-Accurate Status Mapping**: Supports `Watching`, `Paused` (`hold`), `Completed`, `Plan to Watch` (`plantowatch`), and `Dropped`, explicitly omitting `Rewatching` so Suyori Core can degrade unsupported statuses safely.
- **Delta Sync, Ratings, and Deletions**: Supports `date_from` delta queries, normalized 10-point score scaling via `/sync/ratings`, list updates via `/sync/add-to-list`, and removals via `/sync/history/remove`.
- **OAuth 2.0 Account Linking**: Builds Simkl authorization URLs and exchanges authorization codes using a `file://`-mounted client secret.

## Configuration

| Environment Variable | Required | Description |
| --- | --- | --- |
| `SUYORI_LISTEN_ADDR` | No | Listen address (default `0.0.0.0:8081`) |
| `SIMKL_API_BASE` | No | Simkl API base URL (default `https://api.simkl.com`) |
| `SIMKL_OAUTH_AUTHORIZE_URL` | No | OAuth authorize endpoint (default `https://simkl.com/oauth/authorize`) |
| `SIMKL_OAUTH_TOKEN_URL` | No | OAuth token endpoint (default `{SIMKL_API_BASE}/oauth/token`) |
| `SIMKL_CLIENT_ID` | No | Simkl application client ID (`simkl-api-key` header and OAuth) |
| `SIMKL_CLIENT_SECRET_FILE` | No | `file://` path to Simkl OAuth client secret |
| `SIMKL_TIMEOUT_MS` | No | Outbound HTTP request timeout in milliseconds (default `10000`) |

## Documentation & Contracts

- Operator setup and deployment guides: [`suyori-project/docs`](https://github.com/suyori-project/docs)
- Wire contracts (`suyori.plugin.v1.LibraryPluginService`): [`suyori-project/contracts`](https://github.com/suyori-project/contracts)

## Building and Testing

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```
