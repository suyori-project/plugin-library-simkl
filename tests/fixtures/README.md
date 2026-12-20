# Simkl protocol fixtures

The JSON files contain only the fields needed for the wire tests. No linked Simkl account is required.

- `client-id-failed.json` is the live HTTP 412 response from an unauthenticated `GET https://api.simkl.com/sync/activities` on 20 December 2026. The gateway returned the same error code for the shows list and user settings.
- `activities.json` uses the library sections from `active_user` in [Get Last Activities](https://api.simkl.org/api-reference/simkl/get-activities).
- `anime.json`, `shows.json` and `movies.json` each use one row from [Get all items](https://api.simkl.org/api-reference/simkl/get-all-items). The OpenAPI examples are `anime_with_mapped_tvdb_seasons`, `extended_full_with_seasons` and `movies_completed_filtered`. Titles and display metadata are omitted.
- `history.json` uses `add_show_episodes_via_seasons` in [Add to History](https://api.simkl.org/api-reference/simkl/add-to-history).
- `application.txt` is a test value for exercising a read-only credential mount.

Run the wire suite against the production binary with `cargo test --locked --test simkl_wire`. To run the same tests against a disposable container on Linux, use rootless Podman.

```sh
podman build -t localhost/suyori-simkl:test .
SUYORI_TEST_IMAGE=localhost/suyori-simkl:test cargo test --locked --test simkl_wire
```

The harness uses host networking to reach a loopback-only fixture. Each service instance listens on a temporary loopback port. The image runs read-only without Linux capabilities.
