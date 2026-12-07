# What Grafana needs from the Loki API

Researched 2026-12 from the sources below; the spec the `api` module implements.

Sources: github.com/grafana/grafana-loki-datasource (`pkg/loki/{api.go,healthcheck.go,step.go,loki.go}`, `src/{datasource.ts,LanguageProvider.ts,LogContextProvider.ts,querySplitting.ts,LiveStreams.ts}`), github.com/grafana/grafana-prometheus-datasource (`pkg/promlib/converter/prom.go`), github.com/grafana/logs-drilldown v3.2 (`src/services/*`, `src/Components/*`), github.com/grafana/loki (`docs/sources/reference/loki-http-api.md`, `pkg/loghttp/{params.go,tail.go}`, `pkg/querier/tail/`, `pkg/util/marshal/`, `pkg/loki/drilldown_config.go`, `pkg/querier/queryrange/volume.go`, `pkg/pattern/{drain/,ingester_querier.go}`).

## Request paths

- Data queries come from Grafana's backend: `GET /loki/api/v1/query` / `query_range`. Headers: always `X-Loki-Response-Encoding-Flags: categorize-labels`; maybe `X-Query-Tags`, `X-Scope-OrgID` (ignorable).
- Metadata ("resource") calls are proxied by the plugin to `GET <url>/loki/api/v1/<path>?<query>`. 2xx bodies pass through; 4xx become `{"message": <your .message or text>}`; 5xx become plugin errors.
- Query splitting is on by default: range queries arrive as ≤1 day sub-requests, several per panel.

## Endpoints

| Endpoint | Needed by | Notes |
|---|---|---|
| `GET /loki/api/v1/query` | health check, instant panels, Drilldown log count | `query`, `direction`, `limit`, `time` |
| `GET /loki/api/v1/query_range` | everything | `query`, `direction`, `limit`, `start`, `end` (ns), `step="<n>ms"` (ignore for log queries). start inclusive, end exclusive (log context relies on it) |
| `GET /loki/api/v1/labels` | label browser, variables, log context | `start`, `end`, optional `query`. Only indexed (stream) labels |
| `GET /loki/api/v1/label/<name>/values` | same | `start`, `end`, optional `query`. Also asked for `__stream_shard__` (empty list is fine) |
| `GET /loki/api/v1/series` | label browser | `match[]`, `start`, `end` |
| `GET /loki/api/v1/index/stats` | query size estimate (errors ignored) | `{"streams":1,"chunks":1,"entries":1,"bytes":1}` |
| `GET /loki/api/v1/index/volume` | **Drilldown landing page** | `query={service_name=~`.+`}` (+ extra matchers), ISO `start`/`end`, `limit=5000`. Group by every label named in the selector. Vector result |
| `GET /loki/api/v1/detected_labels` | Drilldown tabs, Labels tab | `query` may be **empty**. `{"detectedLabels":[{"label":"cluster","cardinality":3}]}`; Loki omits all-ID-like labels except cluster/namespace/instance/pod |
| `GET /loki/api/v1/detected_fields` | Drilldown Fields tab | `query` is a full log pipeline. `{"fields":[{"label":"status","type":"int","cardinality":5,"parsers":["logfmt"]}, {"label":"method","type":"string","cardinality":4,"parsers":["json"],"jsonPath":["request","method"]}, {"label":"pod","type":"string","cardinality":3,"parsers":null}],"limit":1000}`. `parsers: null` = structured metadata. Types `string int float boolean duration bytes`. Drilldown hides `level`, `level_extracted`, `detected_level` |
| `GET /loki/api/v1/detected_field/<name>/values` | Drilldown field value pickers | `{"values":["GET","POST"],"limit":1000}` |
| `GET /loki/api/v1/patterns` | Drilldown Patterns tab | `query={service_name="api"}` (selector only), ISO `start`/`end`, `step` = panel interval (e.g. `15s`). `{"status":"success","data":[{"pattern":"ts=<_> level=info msg=<_>","level":"info","samples":[[<unix s>,<count>]]}]}`, most frequent first (Loki: at most 300, step ≥ 10s). Drilldown merges entries with the same pattern across levels, keeps 500 and filters with `\|> "<pattern>"`, so a pattern must match its lines under `\|>` |
| `GET /loki/api/v1/drilldown-limits` | Drilldown (optional) | if 200, **must** contain `limits`: `{"limits":{"retention_period":"0s","max_entries_limit_per_query":5000,"volume_enabled":true,"discover_log_levels":true},"pattern_ingester_enabled":true,"version":"3.6.0"}`. `pattern_ingester_enabled: false` turns off Drilldown's patterns queries |
| `GET /loki/api/v1/status/buildinfo`, `format_query`, `index/volume_range` | never called | not served |
| `/loki/api/v1/tail` (websocket) | Explore Live only | Browser websocket through the datasource proxy: only `query`, no headers. Messages `{"streams":[{"stream":{…},"values":[["<ns>","line"]]}]}`. A close frame's reason is shown as the error; code 1006 is retried every 5s |

Health check: instant `vector(1)+vector(1)` at `time=4000000000` (10 digits → **seconds**). Must return exactly one series with value 2:
`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[4,"2"]}]}}`

## Response formats

- `data.resultType` is mandatory. Errors: non-2xx with `{"message": …}` or `status:"error"` + `errorType`/`error`. Top-level `warnings: [..]` become notices.
- Streams: `{"stream":{…},"values":[["<ns string>","line"]]}`, ordered by `direction`; `limit` is total across streams.
- Matrix: `{"metric":{…},"values":[[<secs number>,"<value string>"]]}` ascending. Vector: `"value":[secs,"v"]`. Scalar: `"result":[secs,"v"]`.
- `data.stats` is optional (`stats.summary.{totalBytesProcessed,totalLinesProcessed,execTime,…}`).
- **categorize-labels** (recommended): set `data.encodingFlags: ["categorize-labels"]`; then **every** value is a 3-tuple whose third element is `{}` or `{"structuredMetadata":{…},"parsed":{…}}` (empty groups omitted), and `stream` holds indexed labels only. Never send 3-tuples without the flag.
- Level: Grafana uses `detected_level ?? level` from the merged labels.

## Logs Drilldown

- Service list: `index/volume` over the primary label (default `service_name`, must be an indexed label); other tabs from `detected_labels` with empty query.
- `detected_level` is structured metadata (no parser needed). Values `debug info warn error fatal critical trace unknown`. Series without it show as "logs".
- Queries it sends (after Grafana substitutes `$__auto`/`$__range`; expect runs of whitespace):
  - `sum by (detected_level) (count_over_time({ service_name="api", cluster="prod" } [1m]))`
  - ``{service_name=`api` } | detected_level=`error` or detected_level=`` ``
  - `{service_name="api"} | detected_level="error" | pod="p1" |> "ts=<_> msg=<_>" |= "timeout" |~ "(?i)foo" | json | logfmt | drop __error__, __error_details__ | status="500" | line_format "{{.request_body}}"`
  - `sum(count_over_time({service_name="api"} [1m])) by (detected_level)`, instant `sum(count_over_time({service_name="api"} [3600s]))`
  - `sum(count_over_time({service_name="api" ,cluster != ""} [1m])) by (cluster)`
  - `sum by (method) (count_over_time({service_name="api"} | json method="[\"method\"]" | drop __error__, __error_details__ | method!="" [1m]))`
  - `sum by (pod) (count_over_time({service_name="api"} | pod!="" [1m]))` (structured metadata)
  - `avg_over_time({service_name="api"} | logfmt | unwrap duration(latency) | __error__="" [1m]) by ()`
  - `sum by (f) (count_over_time(<base> | keep f [3600s]))`
  - Explore volume: `sum by (level, detected_level) (count_over_time({app="x"} |= "err" | drop __error__ [1m]))`

## Parameters

- `start`/`end`/`time` (Loki `parseTimestampValue`): contains `.` → float seconds; integer ≤10 digits → seconds, else ns; otherwise RFC3339Nano. Defaults: end = now, start = end − 1h.
- `step`: float seconds or Prometheus duration (Grafana sends `<n>ms`). Default `max(floor(range_s/250), 1)`s.
- `direction`: `backward` (default) / `forward`, case-insensitive.
- `limit`: default 100; Grafana sends maxLines (1000). Ignore for metric queries.
