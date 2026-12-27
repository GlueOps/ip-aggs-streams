# ip-agg-streams

The busiest client IPs of the last 24 hours (a rolling window), counted from the spans, with only the top 10 pushed to
Prometheus:

```sql
SELECT ip, count(*) FROM requests WHERE ts > now() - interval 24 hour GROUP BY ip ORDER BY count(*) DESC LIMIT 10
```

```
apps ─OTLP─▶ otel-collector ─┬─▶ Tempo (unchanged)
                             └─ traces/ip_agg: SERVER spans, client IP attribute only ─▶ kafka/ip_agg ─▶ topic otlp-spans-ip
                                                   │
                       ip-agg-streams (Kafka Streams, StatefulSet)
                         parse SERVER spans → (ip, count) per message; nothing else of the span is kept
                         repartition by IP → count per IP per hour + running 24h total per IP (RocksDB, changelog in Kafka)
                         every minute: the last 24h's top 10 → remote write ─▶ both Prometheus replicas ─▶ Grafana
```

Every IP of the window is counted in the app's state, so an IP that is never the busiest in any single minute but busy
all day is still ranked correctly. Prometheus only gets the top list: `TOP_IPS + 3` series per pod (13 with the
default), the same at 1k or 10M distinct IPs.

## How the window rolls

Requests are counted per IP per hour (`WINDOW_BUCKET`, aligned to the full UTC hour), and each IP also has a running
total over the window. A request adds to both. When the clock passes a full hour, the hour that is now more than
`WINDOW_SIZE` (24h) old is subtracted from the totals; an IP whose total reaches 0 is removed. So the window moves one
hour at a time and covers between 24h and 25h: at 09:20 it counts from 09:00 the day before.

- The totals are what each push reads: one scan of the pod's IPs, keeping only the top `TOP_IPS` in memory.
- The hourly counts are the source of truth and are changelogged to Kafka. The totals are not: whenever a task starts
  (pod restart, partition moved to another pod) they are rebuilt from the hourly counts, so a crash in the middle of a
  subtraction cannot leave them wrong.
- Time is the wall clock. A request is counted into the hour of its record timestamp; one older than the window is
  dropped (`ipagg_records_outside_window_total`), one stamped in the future goes into the current hour.
- A smaller `WINDOW_BUCKET` (e.g. `10m`) makes the edge more precise but keeps up to one key per IP per bucket it was
  seen in.

## Pushed metrics (remote write)

| Metric | Labels | Meaning |
|---|---|---|
| `ip_agg_top_ip_requests` | `window`, `ip` | requests in the window of one of its top `TOP_IPS` IPs |
| `ip_agg_unique_ips` | `window` | distinct IPs in the window (exact) |
| `ip_agg_requests` | `window` | requests in the window |
| `ip_agg_last_push_timestamp_seconds` | | heartbeat (Prometheus has no `up` for pushed data) |

All carry `job="ip-agg-streams"` and `instance=<pod>`. `window` is `WINDOW_SIZE`, e.g. `24h`. Samples are stamped with
the push time, every `PUSH_INTERVAL` (60s). An IP that drops out of the top list gets a staleness marker, so it leaves
`topk()` at once.

Health metrics are scraped (ServiceMonitor, `/actuator/prometheus`), prefixed `ipagg_` plus Kafka Streams' own:
`ipagg_input_spans_total{result}`, `ipagg_input_messages_failed_total`, `ipagg_pushes_total{result}`,
`ipagg_records_outside_window_total`, `ipagg_remote_write_series_total{result}`, `ipagg_window_last_push_seconds`,
`kafka_consumer_fetch_manager_records_lag_max`.

### Queries

```promql
# top 10 IPs of the last 24h (as of the last push)
topk(10, max by (ip) (ip_agg_top_ip_requests{window="24h"}))

# distinct IPs and requests of the last 24h
sum(ip_agg_unique_ips{window="24h"})
sum(ip_agg_requests{window="24h"})

# the top 10 of the 24h before a past moment: run the first query as an instant query at that time
```

- `max by (ip)`, not `sum by (ip)`: each IP lives on one pod, but right after a rebalance two pods can report the same
  IP.

## Why the top 10 is exact

The repartition step is keyed by IP, so every request of an IP is counted on the same partition and pod, and that pod
has the IP's complete count for the window. Each pod's top 10 over its own IPs is therefore exact for them, the global top
10 is always inside the union of the pods' top 10s, and `topk()` across pods gives the exact answer.

## When it pushes

Every `PUSH_INTERVAL` (60s), the window's current top list. There is no "final" list: the window never closes. After a
restart the hourly counts are restored from the changelog, the totals rebuilt, and pushing resumes.

## Deploy (GlueOps cluster)

k8s-monitoring-helm deploys the app (`ip_agg_streams`). The steps below are for a cluster without it. Do not run both: they
share the consumer group and topics, so each would count only part of the requests, and `run.sh reset` would delete the
platform app's counts.

1. Pick an image: every release publishes `ghcr.io/glueops/ip-aggs-streams:vX.Y.Z` (see [Releases](#releases)), or build
   your own: `docker build -t <registry>/ip-agg-streams:<tag> . && docker push <registry>/ip-agg-streams:<tag>`
2. Start the app (creates `otlp-spans-ip` with 3 partitions on the Tempo broker in an init container):
   `IMAGE=ghcr.io/glueops/ip-aggs-streams:vX.Y.Z ./deploy/run.sh apply`
3. Turn on the span copy in `otel-resources-helm`: `collector.ipAggKafka.enabled: true`. The copy runs in its own
   pipeline that drops everything but SERVER spans and their client IP (`collector.ipAggKafka.keepAttributes`):
   `http.target`, `http.route`, `http.method`, every other attribute, the span name, events and resource attributes
   never reach Kafka. Tempo still gets the full spans.
4. Import `deploy/grafana-dashboard.json` into Grafana (top 10, unique IPs and requests of the last 24h).
5. Load + check (in `../ip-loadtest`): `IP_MODE=heavy DISTINCT_IPS=1000000 ./run.sh start`, wait 2–3 minutes,
   `./run.sh streams` → expects the 10 heavy IPs as the window's top 10, in order.

`./deploy/run.sh status` shows pods, the last push per pod and the consumer lag; `./deploy/run.sh views` the window's top
list as JSON straight from a pod. Coming from the daily (or per-minute) version: `./deploy/run.sh delete &&
./deploy/run.sh reset` first; it also removes the daily version's `ip-day-counts` changelog topic.

Settings (env, see `deploy/run.sh` and `application.yaml`): `TOP_IPS` (10), `WINDOW_SIZE` (24h), `WINDOW_BUCKET` (1h),
`PUSH_INTERVAL` (60s), `REPLICAS`, `STREAM_THREADS`, `PARTITIONS`, `IP_ATTRIBUTES`, `INPUT_FORMAT` (`otlp_proto`/`otlp_json`,
must match the collector's `encoding`; `tempo` for Tempo's own `tempo-traces` topic).

## Run locally against the cluster (nothing deployed)

`deploy/local.sh` runs the app on your machine. It reads Tempo's own `tempo-traces` topic through a port-forward, so the
collector change isn't needed, and remote-writes to both Prometheus replicas through port-forwards. Grafana shows the
data under `instance="local-<you>"`.

```sh
# once: the broker advertises its in-cluster name, point it at the port-forward
echo "127.0.0.1 glueops-core-tempo-kafka.glueops-core-monitoring.svc.cluster.local" | sudo tee -a /etc/hosts

./deploy/local.sh setup    # only if Java 21+ is missing: JDK 21 into ~/.local/jdk-21 and Maven 3.9 → ~/.local/maven
./deploy/local.sh run      # needs kubectl on the GlueOps context, curl, python3; Ctrl-C stops app + port-forwards
./deploy/local.sh check    # 2nd terminal: span counters, consumer lag, the window's top IPs
./deploy/local.sh reset    # afterwards: drop the consumer group (ip-agg-local-<you>), its 2 internal topics, local state
```

Run `reset` once before the first run of this version if you ran an earlier one: it drops the daily version's changelog
topic, and the per-minute version's repartition topic can still hold records keyed `ip␟method␟route`, which would be
counted as if they were IPs.

- **Tempo is not touched.** The app reads with its own consumer group from the latest offset. Tempo's block-builders
  and live-stores keep their own offsets.
- **`INPUT_FORMAT=tempo`** decodes Tempo 3's record format: `tempopb.PushBytesRequest`, where field 2 holds one marshalled
  `tempopb.Trace` per entry, wire-compatible with OTLP `TracesData` (`grafana/tempo` `pkg/ingest/encoding.go`,
  `modules/distributor`). It is Tempo's internal format, not a public contract. If a Tempo upgrade changes it,
  `ipagg_input_messages_failed_total` rises. Use `otlp-spans-ip` for anything beyond the test.
- **Check the counters first.** `ipagg_input_spans_total{result="counted"}` must grow. If only `skipped_no_ip` grows,
  the spans reaching Tempo carry no `client.address` / `http.client_ip` / `net.peer.ip`.
- **Bandwidth.** All of the cluster's trace volume crosses the port-forward to your machine. That's fine for the load
  test, but not for a busy cluster.
- The scraped health panels of the dashboard stay empty, because there's no ServiceMonitor for a local process. Use
  `check` or `localhost:18090/actuator/prometheus` instead. `../ip-loadtest/run.sh streams` checks the window's top 10
  in Prometheus.

## Build and test

```sh
mvn test        # parser, IP normalizer, window view, remote-write encoding, staleness, rolling window (TopologyTestDriver),
                # restart with counted data (in-process Kafka broker)
mvn package     # target/ip-agg-streams-0.1.0-SNAPSHOT.jar
```

## Releases

[Conventional Commits](https://www.conventionalcommits.org/) on `main` drive the version:

- `.github/workflows/release-please.yaml` keeps a release PR open that bumps the version and updates `CHANGELOG.md`.
  Merging it creates the GitHub release and the `vX.Y.Z` tag. `feat:` bumps the minor version, `fix:` the patch.
- `.github/workflows/container_image.yaml` runs on that tag and pushes the image to `ghcr.io/glueops/ip-aggs-streams`,
  tagged with the version, `latest` and the short and long commit SHA. A push to a branch publishes a test image,
  tagged with the branch name and the short and long commit SHA. `.github/workflows/cleanup_images.yaml` deletes test
  images older than 5 days, except the newest 5.
- `.github/workflows/test.yaml` runs `mvn test` on every pull request.

## Limits of the POC

- **The window moves in whole hours** (`WINDOW_BUCKET`): it covers 24h to 25h, not exactly 24h.
- **State is one key per IP per hour it was seen in**, kept 26h, plus one total per IP in the window. An IP seen once a
  day costs 2 keys; one seen every hour costs 25. At 1M IPs that is ~2M–25M keys (~0.2–2.5 GB of RocksDB across the
  pods, ~50–100 B a key), versus ~1M for the daily version. Each push scans the totals of the pod's IPs.
- **A restart restores the hourly counts from the changelog and rebuilds the totals** before pushing again; at a few
  million keys that is tens of seconds to a few minutes.
- **No closed results.** A daily report ("top IPs of Nov 29") is not kept; query Prometheus at a past time for the 24h
  before it.
- **Only the top list reaches Prometheus.** The count of an IP outside the top 10 is in the app's state, not in
  Prometheus; search Tempo or Loki for a specific IP.
- **Record time** is the Kafka record timestamp (when the collector or Tempo wrote the batch), not the span's own time.
- **Shared broker.** By default the topics live on Tempo's single broker (emptyDir). A broker restart loses the
  unconsumed spans, the app's changelog (the hourly counts) and the input topic. If Kafka Streams then fails, the
  `kafkaStreams` liveness check goes DOWN and the pod restarts. Use a dedicated, replicated Kafka beyond the POC.
- **At-least-once.** A crash between processing and commit can count a batch twice.
