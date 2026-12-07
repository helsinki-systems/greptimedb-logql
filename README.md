# greptime-logql

Serves Loki's query API (LogQL) on top of [GreptimeDB](https://greptime.com), so Grafana's Loki
datasource, Explore and Logs Drilldown can read logs stored in GreptimeDB.

GreptimeDB accepts Loki pushes (`/v1/loki/api/v1/push`), so Promtail, Alloy and other Loki
clients can ship logs to it, but it doesn't speak LogQL. Reading those logs back means writing SQL
in Grafana's GreptimeDB or MySQL datasource and giving up the Loki UX: the label browser, log
context, the logs volume histogram and Logs Drilldown. greptime-logql sits between Grafana and
GreptimeDB and answers the Loki API instead.

## How it works

- Each LogQL query is parsed and as much of it as possible is pushed down into SQL over
  GreptimeDB's HTTP API: stream selectors, line filters, the time range, ordering and limits.
- Whatever SQL can't express (e.g. parsers such as `| json` and filters on the labels they
  extract) runs in-process on the rows that come back. `--max-scan-rows` caps how many rows that
  may fetch.
- `detected_level` is derived the way Loki does it, so Drilldown's level breakdown works.
- Drilldown's patterns are computed per request, as there is no pattern ingester: the newest
  10,000 lines the query selects are clustered per `detected_level` with Drain, the
  algorithm Loki uses, and counted per step. Each pattern works as a `|>` filter on its lines.
- Stream labels are the table's string tag columns; Loki's structured metadata lives in its
  `structured_metadata` JSON column. The table's schema is read from
  `information_schema` and refreshed every `--schema-refresh`, so labels added by new pushes show
  up without a restart.
- It's stateless: no storage of its own, and any number of instances can run side by side.

## Configuration

Every flag can also be set through the environment variable next to it. `greptime-logql --help`
lists them all.

| Flag | Env | Default | |
|---|---|---|---|
| `--listen` | `LISTEN` | `127.0.0.1:3100` | Address the Loki API listens on |
| `--greptime-url` | `GREPTIME_URL` | `http://127.0.0.1:4000` | GreptimeDB HTTP API |
| `--greptime-database` | `GREPTIME_DATABASE` | `public` | |
| `--greptime-table` | `GREPTIME_TABLE` | `loki_logs` | Table the Loki push API writes to |
| `--greptime-line-column` | `GREPTIME_LINE_COLUMN` | `line` | Column holding the log line |
| `--greptime-username` | `GREPTIME_USERNAME` | | |
| `--greptime-password-file` | `GREPTIME_PASSWORD_FILE` | | File containing the password, read once at startup |
| `--greptime-timeout` | `GREPTIME_TIMEOUT` | `60s` | Timeout of a single SQL request |
| `--schema-refresh` | `SCHEMA_REFRESH` | `60s` | How long the table's column list is cached |
| `--max-entries` | `MAX_ENTRIES` | `5000` | Most log lines a query returns |
| `--max-scan-rows` | `MAX_SCAN_ROWS` | `1000000` | Most rows fetched for stages that can't run in SQL |
| `--max-series` | `MAX_SERIES` | `2000` | Most series a metric query returns |
| `--max-points` | `MAX_POINTS` | `11000` | Most points per series in a range query |
| `--max-tails` | `MAX_TAILS` | `32` | Most concurrent live tails; more are closed with an error |
| `--tail-poll-interval` | `TAIL_POLL_INTERVAL` | `1s` | How often a live tail polls GreptimeDB for new lines |
| `--otel-endpoint` | `OTEL_ENDPOINT` | | OTLP gRPC endpoint for traces; needs the `otel` cargo feature |

Logs go to stdout; `RUST_LOG` sets the level (default `info`). Built with `--features otel`, the
service exports a span per request and continues the trace of an incoming W3C `traceparent`
header.

## Grafana

Add a **Loki** datasource (not a GreptimeDB one) with the URL of greptime-logql, e.g.
`http://127.0.0.1:3100`. Save & test should report success. Explore, dashboards and the
*Logs Drilldown* app then work on it like on a Loki datasource. Drilldown groups services by the
`service_name` label, so make sure your log shipper sets it.

## NixOS

The flake provides a package and a NixOS module:

```nix
{
  inputs.greptime-logql.url = "git+https://…/greptime-logql";

  outputs = { nixpkgs, greptime-logql, ... }: {
    nixosConfigurations.logs = nixpkgs.lib.nixosSystem {
      modules = [
        greptime-logql.nixosModules.default
        {
          services.greptime-logql = {
            enable = true;
            listen = "127.0.0.1:3100";
            greptime = {
              url = "http://127.0.0.1:4000";
              username = "grafana";
              passwordFile = "/run/secrets/greptime-password";
            };
            environment.RUST_LOG = "info";
          };
        }
      ];
    };
  };
}
```

The service runs as a `DynamicUser` with a hardened systemd sandbox; the password file is passed
in as a systemd credential, so it only needs to be readable by root. For tracing, set
`package = greptime-logql.packages.${system}.default.override { withOtel = true; }` and
`environment.OTEL_ENDPOINT`.

## Development

```sh
nix develop                          # or direnv
cargo test                           # unit tests; integration tests skip without GREPTIME_URL
scripts/with-greptime cargo test     # starts a throwaway GreptimeDB and runs everything
cargo clippy --all-targets --features otel
```

`nix build` builds the package and runs the unit tests; `nix flake check` does the same.

## Supported LogQL

**Endpoints** (under `/loki/api/v1/`): `query`, `query_range`, `labels`, `label/<name>/values`,
`series`, `index/stats`, `index/volume`, `index/volume_range`, `detected_labels`,
`detected_fields`, `detected_field/<name>/values`, `patterns`, `drilldown-limits`,
`status/buildinfo`, `format_query`, `tail` (websocket, for Explore's Live mode), plus `/ready`.
Responses honour `X-Loki-Response-Encoding-Flags: categorize-labels`.
[docs/grafana-loki-api.md](docs/grafana-loki-api.md) describes what Grafana and Drilldown need
from each.

**Queries**: stream selectors, all line filters (`|=`, `!=`, `|~`, `!~`, `|>`, `!>`, with `or`),
`json`, `logfmt`, `regexp`, `pattern`, `unpack`, label filters (string, number, duration, bytes),
`line_format`, `label_format`, `drop`, `keep`, `decolorize`; all range aggregations incl. unwrapped
ones, vector aggregations (`by`/`without`, `topk`, `sort`, …), binary operators with vector
matching, `label_replace`, `vector()`.

**Pushed down to SQL**: the selector, line filters (`|>` excepted), string label filters on stream
labels, structured metadata and `detected_level`, and `count_over_time`, `rate`,
`bytes_over_time`, `bytes_rate` and `absent_over_time` over such queries, including an enclosing
`sum by (…)`. That covers Drilldown's histograms, so they never pull rows out of GreptimeDB.
Everything else runs in-process on the fetched rows, bounded by `--max-scan-rows`.

### Limitations

- Live tailing polls GreptimeDB every `--tail-poll-interval`. Each poll re-reads the last 10s and
  skips lines it already sent, so lines that arrive up to 10s after their timestamp (e.g. batched
  by the shipper) still show up, once; later ones are missed. A poll sends at most `--max-entries`
  lines, the rest follow with the next poll.
- Pattern counts cover only the 10,000 lines sampled, so over a long range of a busy service
  only its most recent part. Patterns are clustered per level across streams, not per stream
  like in Loki, and some lines that Loki would merge into one pattern stay apart (see
  `src/engine/patterns.rs`).
- Metric queries whose range isn't a multiple of a common divisor with the step (e.g. `[61s]` at a
  60s step) are rejected rather than approximated.
- Series labels include structured metadata, as in Loki 3, so a bare `count_over_time` over lines
  with e.g. trace ids yields one series per id; aggregate with `sum by (…)`.
- `detected_labels` doesn't hide ID-like labels; `detected_fields` samples the newest 1000 lines.
- Log lines sharing a timestamp across a page boundary of the in-process scan may repeat or be
  skipped.
- Templates (`line_format`, `label_format`) support a subset of Go templates (no `range`, `with`,
  variables); unsupported syntax is rejected when the query is parsed. Rendered output is capped
  at 1 MiB per line.
- Queries nested deeper than 64 levels (parentheses, `and`/`or` and operator chains) are rejected.

## License

Copyright © 2026 Helsinki Systems GmbH. Licensed under the Apache License 2.0, see
[LICENSE](LICENSE). Some parts are adapted from MIT, BSD and Apache-2.0 licensed projects, see
[THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).

Not affiliated with Grafana Labs or Greptime. Loki and Grafana are trademarks of Grafana Labs,
GreptimeDB is a trademark of Greptime.
