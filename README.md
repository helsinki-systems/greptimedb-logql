# greptimedb-logql

Serves Loki's query API (LogQL) on top of [GreptimeDB](https://greptime.com), so Grafana's Loki
datasource, Explore and Logs Drilldown can read logs stored in GreptimeDB.

GreptimeDB accepts Loki pushes (`/v1/loki/api/v1/push`), so Promtail, Alloy and other Loki
clients can ship logs to it. It doesn't answer LogQL, though. Without this service, reading those
logs in Grafana means writing SQL in the GreptimeDB or MySQL datasource, which has no label
browser, log context, logs volume histogram or Logs Drilldown. greptimedb-logql runs between Grafana
and GreptimeDB and answers Loki's query API.

## How it works

- The service parses each LogQL query and turns as much of it as it can into SQL, which it
  sends to GreptimeDB's HTTP API. That covers stream selectors, line filters, the time range,
  ordering and limits.
- Stages SQL can't express, such as `| json` and filters on the labels it extracts, run in the
  service on the rows GreptimeDB returns. `--max-scan-rows` caps how many rows that reads.
- `detected_level` follows Loki's rules, so Drilldown's level breakdown works.
- There is no pattern ingester, so the service computes Drilldown's patterns per request. It
  clusters the newest 10,000 matching lines per `detected_level` with Drain, the
  algorithm Loki uses, and counts them per step. Each pattern works as a `|>` filter on its lines.
- Stream labels are the table's string tag columns. Loki's structured metadata is in the
  `structured_metadata` JSON column. The service reads the columns from `information_schema`
  every `--schema-refresh`, so labels from new pushes appear without a restart.
- The service keeps no state, so several instances can run side by side.

## Configuration

Each flag can also be set with the environment variable next to it. `greptimedb-logql --help`
lists them all. Durations take Prometheus or Go syntax, such as `90s`, `1h30m` or `1d`.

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
| `--metadata-window` | `METADATA_WINDOW` | `15m` | How much of the end of its range a label lookup scans |
| `--otel-endpoint` | `OTEL_ENDPOINT` | | OTLP gRPC endpoint for traces; needs the `otel` cargo feature |

The service logs to stdout, and `RUST_LOG` sets the level (default `info`). Built with
`--features otel`, it exports a span per request and continues the trace from an incoming W3C
`traceparent` header.

## Grafana

Add a Loki datasource (not a GreptimeDB one) with the URL of greptimedb-logql, for example
`http://127.0.0.1:3100`. "Save & test" should report success. Explore, dashboards and the Logs
Drilldown app then use it like a Loki datasource. Drilldown groups services by the
`service_name` label, so your log shipper has to set it.

## NixOS

The flake provides a package and a NixOS module:

```nix
{
  inputs.greptimedb-logql.url = "github:helsinki-systems/greptimedb-logql";

  outputs = { nixpkgs, greptimedb-logql, ... }: {
    nixosConfigurations.logs = nixpkgs.lib.nixosSystem {
      modules = [
        greptimedb-logql.nixosModules.default
        {
          services.greptimedb-logql = {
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

The service runs as a `DynamicUser` in a hardened systemd sandbox. systemd passes the password
file in as a credential, so only root needs to read it. For tracing, set
`package = greptimedb-logql.packages.${system}.default.override { withOtel = true; }` and
`environment.OTEL_ENDPOINT`.

## Development

```sh
nix develop                          # or direnv
cargo test                           # unit tests; integration tests skip without GREPTIME_URL
scripts/with-greptime cargo test     # starts a throwaway GreptimeDB and runs everything
cargo clippy --all-targets --features otel
```

`nix build` and `nix flake check` both build the package and run the unit tests. CI checks
formatting and clippy and runs the full test suite against GreptimeDB on every push and pull
request.

## Supported LogQL

### Endpoints

Under `/loki/api/v1/`: `query`, `query_range`, `labels`, `label/<name>/values`, `series`,
`index/stats`, `index/volume`, `detected_labels`, `detected_fields`,
`detected_field/<name>/values`, `patterns`, `drilldown-limits` and `tail` (a websocket for
Explore's Live mode). `/ready` answers health checks. Responses follow
`X-Loki-Response-Encoding-Flags: categorize-labels`.
[docs/grafana-loki-api.md](docs/grafana-loki-api.md) lists what Grafana and Drilldown need from
each endpoint.

### Queries

- Stream selectors and all line filters (`|=`, `!=`, `|~`, `!~`, `|>`, `!>`, also with `or`).
- The parsers `json`, `logfmt`, `regexp`, `pattern` and `unpack`.
- Label filters on strings, numbers, durations and byte sizes.
- `line_format`, `label_format`, `drop`, `keep` and `decolorize`.
- All range aggregations, including the unwrapped ones.
- Vector aggregations with `by`/`without`, plus `topk`, `sort` and the rest.
- Binary operators with vector matching, `label_replace` and `vector()`.

### What runs in SQL

GreptimeDB evaluates the selector, line filters except `|>`, and string label filters on stream
labels, structured metadata and `detected_level`. It also computes `count_over_time`, `rate`,
`bytes_over_time`, `bytes_rate` and `absent_over_time` over such queries, including an enclosing
`sum by (…)`. Drilldown's histograms are of this kind, so they never read rows out of
GreptimeDB. The service runs everything else on the fetched rows, up to `--max-scan-rows`.

### Limitations

- Live tailing polls GreptimeDB every `--tail-poll-interval`. Each poll reads the last 10
  seconds again and skips lines it already sent. A line that arrives up to 10 seconds after its
  timestamp, for example because the shipper batches, still shows up once. Later lines are
  missed. A poll sends at most `--max-entries` lines, and the next poll sends the rest.
- Pattern counts come from the newest 10,000 matching lines. Over a long range of a busy service
  they cover only the most recent part. The service clusters lines per level across streams,
  where Loki clusters per stream, and keeps some lines apart that Loki would merge (see
  `src/engine/patterns.rs`).
- The service rejects a metric query whose range and step share no useful divisor, such as
  `[61s]` at a 60s step, instead of approximating it.
- Series labels include structured metadata, as in Loki 3. A bare `count_over_time` over lines
  with trace ids returns one series per id. Use `sum by (…)` to aggregate.
- Label lookups only scan the last `--metadata-window` of their range. GreptimeDB reads every
  row in the range, and Grafana asks for six hours. Labels that only occur earlier don't show up
  in the label browser, but queries still find them.
- `detected_labels` doesn't hide ID-like labels. `detected_fields` samples the newest 1000 lines.
- When the service scans rows itself, lines that share a timestamp at a page boundary may repeat
  or be skipped.
- Templates in `line_format` and `label_format` support part of Go's template language, without
  `range`, `with` or variables. The parser rejects unsupported syntax. A template can add at most
  1 MiB to a line.
- The parser rejects queries nested deeper than 64 levels, counting parentheses, `and`/`or`
  chains and operator chains.

## License

Copyright © 2026 Helsinki Systems GmbH. Licensed under the Apache License 2.0, see
[LICENSE](LICENSE). Some parts are adapted from MIT, BSD and Apache-2.0 licensed projects, see
[THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES).

Not affiliated with Grafana Labs or Greptime. Loki and Grafana are trademarks of Grafana Labs,
GreptimeDB is a trademark of Greptime.
