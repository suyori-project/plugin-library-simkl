# Suyori Simkl library sync

Connect a Simkl account to synchronize anime, shows and movies with [Suyori](https://github.com/suyori-project).

This plugin is pre-alpha. The [wire tests](tests/fixtures/README.md) use a local Simkl fixture and the real plugin. Live account writes have not been verified. See [issue #1](https://github.com/suyori-project/plugin-library-simkl/issues/1).

## Sync behavior

- Anime, shows and movies use separate [watchlists](https://api.simkl.org/conventions/list-statuses). Movies support planned, completed and dropped. Shows and anime also support watching and paused. Rewatch sessions are unsupported.
- Episode updates preserve season and episode numbers. Anime can also use a sequential count. For shows, send the actual episode references because a count alone cannot identify the season.
- The plugin checks [activities](https://api.simkl.org/guides/sync) before pulling changes. It reads rating changes separately and returns a complete snapshot after removals so Core can detect deleted entries. If a paged pull becomes stale, restart it from the last completed cursor.
- Removing an entry clears its rating and watch history. Use `clear_score` or a score of zero to clear only the rating. An omitted score leaves the previous rating unchanged. A [null user rating](https://api.simkl.org/api-reference/simkl/get-user-ratings) confirms removal.
- Account linking uses [Simkl AUTH V1](https://api.simkl.org/api-reference/auth-v1) app credentials. This flow has no refresh grant. AUTH V2 credentials require a different authorization flow.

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

## Documentation and contracts

- Operator setup and deployment guides: [`suyori-project/docs`](https://github.com/suyori-project/docs)
- Wire contracts (`suyori.plugin.v1.LibraryPluginService`): [`suyori-project/contracts`](https://github.com/suyori-project/contracts)

## Building and Testing

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
cargo-deny check
```

The [wire test guide](tests/fixtures/README.md) covers fixture provenance and how to test the container.
