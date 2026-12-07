# What Grafana needs from the Loki API

This is the spec the `api` module implements. It comes from reading the sources below in
December 2026.

Sources:
- github.com/grafana/grafana-loki-datasource: `pkg/loki/{api.go,healthcheck.go,step.go,loki.go}`,
  `src/{datasource.ts,LanguageProvider.ts,LogContextProvider.ts,querySplitting.ts,LiveStreams.ts}`
- github.com/grafana/grafana-prometheus-datasource: `pkg/promlib/converter/prom.go`
- github.com/grafana/logs-drilldown v3.2: `src/services/*`, `src/Components/*`
- github.com/grafana/loki: `docs/sources/reference/loki-http-api.md`,
  `pkg/loghttp/{params.go,tail.go}`, `pkg/querier/tail/`, `pkg/util/marshal/`,
  `pkg/loki/drilldown_config.go`, `pkg/querier/queryrange/volume.go`,
  `pkg/pattern/{drain/,ingester_querier.go}`

## Request paths

- Grafana's backend sends data queries to `GET /loki/api/v1/query` and `query_range`. It always
  sets `X-Loki-Response-Encoding-Flags: categorize-labels` and sometimes `X-Query-Tags` or
  `X-Scope-OrgID`, which we ignore.
- The plugin proxies metadata ("resource") calls to `GET <url>/loki/api/v1/<path>?<query>`.
  It passes 2xx bodies through, wraps 4xx bodies as `{"message": <your .message or text>}` and
  turns 5xx into plugin errors.
- Query splitting is on by default. Range queries arrive as sub-requests of at most one day,
  several per panel.

## Endpoints

| Endpoint | Used by | Notes |
|---|---|---|
| `GET /loki/api/v1/query` | health check, instant panels, Drilldown log count | Params `query`, `direction`, `limit`, `time`. |
| `GET /loki/api/v1/query_range` | everything | Params `query`, `direction`, `limit`, `start`, `end` (ns) and `step="<n>ms"`, which log queries ignore. `start` is inclusive and `end` exclusive; log context relies on that. |
| `GET /loki/api/v1/labels` | label browser, variables, log context | Params `start`, `end`, optional `query`. Returns indexed (stream) labels only. |
| `GET /loki/api/v1/label/<name>/values` | same | Params `start`, `end`, optional `query`. Grafana also asks for `__stream_shard__`; an empty list is fine. |
| `GET /loki/api/v1/series` | label browser | Params `match[]`, `start`, `end`. |
| `GET /loki/api/v1/index/stats` | query size estimate, which ignores errors | `{"streams":1,"chunks":1,"entries":1,"bytes":1}` |
| `GET /loki/api/v1/index/volume` | Drilldown landing page | `query={service_name=~`.+`}` plus extra matchers, ISO `start`/`end`, `limit=5000`. Groups by every label named in the selector and returns a vector. |
| `GET /loki/api/v1/detected_labels` | Drilldown tabs, Labels tab | `query` may be empty. Returns `{"detectedLabels":[{"label":"cluster","cardinality":3}]}`. Loki leaves out labels whose values all look like IDs, except cluster, namespace, instance and pod. |
| `GET /loki/api/v1/detected_fields` | Drilldown Fields tab | `query` is a full log pipeline. Returns `{"fields":[{"label":"status","type":"int","cardinality":5,"parsers":["logfmt"]}, {"label":"method","type":"string","cardinality":4,"parsers":["json"],"jsonPath":["request","method"]}, {"label":"pod","type":"string","cardinality":3,"parsers":null}],"limit":1000}`. `parsers: null` marks structured metadata. Types are `string int float boolean duration bytes`. Drilldown hides `level`, `level_extracted` and `detected_level`. |
| `GET /loki/api/v1/detected_field/<name>/values` | Drilldown field value pickers | `{"values":["GET","POST"],"limit":1000}` |
| `GET /loki/api/v1/patterns` | Drilldown Patterns tab | `query={service_name="api"}` (a selector), ISO `start`/`end`, `step` set to the panel interval such as `15s`. Returns `{"status":"success","data":[{"pattern":"ts=<_> level=info msg=<_>","level":"info","samples":[[<unix s>,<count>]]}]}`, most frequent first. Loki returns at most 300 patterns with a step of at least 10s. Drilldown merges equal patterns across levels, keeps 500 and filters with `\|> "<pattern>"`, so each pattern has to match its own lines under `\|>`. |
| `GET /loki/api/v1/drilldown-limits` | Drilldown, optional | A 200 response has to contain `limits`: `{"limits":{"retention_period":"0s","max_entries_limit_per_query":5000,"volume_enabled":true,"discover_log_levels":true},"pattern_ingester_enabled":true,"version":"3.6.0"}`. With `pattern_ingester_enabled: false` Drilldown sends no patterns queries. |
| `GET /loki/api/v1/status/buildinfo`, `format_query`, `index/volume_range` | nothing | We don't serve them. |
| `/loki/api/v1/tail` (websocket) | Explore Live mode | The browser connects through the datasource proxy and sends only `query`, without headers. Messages look like `{"streams":[{"stream":{…},"values":[["<ns>","line"]]}]}`. Grafana shows a close frame's reason as the error and retries code 1006 every 5 seconds. |

The health check runs the instant query `vector(1)+vector(1)` at `time=4000000000`. That value
has 10 digits, so it means seconds. The response has to contain exactly one series with the
value 2:
`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[4,"2"]}]}}`

## Response formats

- Every response needs `data.resultType`. Errors are either a non-2xx status with
  `{"message": …}` or `status:"error"` with `errorType` and `error`. Grafana shows a top-level
  `warnings` array as notices.
- A stream looks like `{"stream":{…},"values":[["<ns string>","line"]]}`. Entries follow
  `direction`, and `limit` counts across all streams.
- A matrix series looks like `{"metric":{…},"values":[[<seconds>,"<value>"]]}` with ascending
  times. A vector sample has `"value":[seconds,"v"]` and a scalar has `"result":[seconds,"v"]`.
- `data.stats` is optional. We don't send it.
- With categorize-labels, the response sets `data.encodingFlags: ["categorize-labels"]`. Every
  value is then a 3-tuple whose third element is `{}` or
  `{"structuredMetadata":{…},"parsed":{…}}`, leaving out empty groups, and `stream` holds only
  indexed labels. A response without the flag must not contain 3-tuples.
- Grafana takes the level from `detected_level`, else from `level`, in the merged labels.

## Logs Drilldown

- The service list comes from `index/volume` over the primary label, `service_name` by default,
  which has to be an indexed label. The other tabs come from `detected_labels` with an empty
  query.
- `detected_level` is structured metadata, so filtering on it needs no parser. Its values are
  `debug info warn error fatal critical trace unknown`. Drilldown shows series without it as
  "logs".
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

- `start`, `end` and `time` follow Loki's `parseTimestampValue`. A value containing `.` is float
  seconds. An integer with up to 10 digits is seconds, a longer one nanoseconds. Anything else
  is RFC3339Nano. By default `end` is now and `start` is one hour before `end`.
- `step` is float seconds or a Prometheus duration; Grafana sends `<n>ms`. The default is
  `max(floor(range_s/250), 1)` seconds.
- `direction` is `backward` (the default) or `forward`, compared case-insensitively.
- `limit` defaults to 100. Grafana sends its max lines setting, 1000 by default. Metric queries
  ignore it.
