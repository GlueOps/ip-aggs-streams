# ip-agg-streams

The 10 busiest client IPs of the last 24 hours, counted from the spans and pushed to Prometheus:

```sql
SELECT ip, count(*) FROM requests WHERE ts > now() - interval 24 hour GROUP BY ip ORDER BY count(*) DESC LIMIT 10
```

```
apps ─OTLP─▶ otel-collector ─┬─▶ Tempo
                             └─ SERVER spans, client IP only ─▶ Kafka topic otlp-spans-ip
                                                                      │
                     ip-agg-streams: requests per IP per hour, in memory
                       every 30 s: changed counts ─▶ Kafka topic top-ips-state
                       every 60 s: top 10 ─▶ remote write ─▶ every Prometheus replica ─▶ Grafana
```

Every IP of the window is counted, so an IP that is never the busiest in any single minute but busy all day is still
ranked correctly. Prometheus only gets 13 series, however many IPs there are.

k8s-monitoring-helm deploys it (`ip_agg_streams`) and turns on the collector's copy of the spans.

## How it counts

- **Window:** requests are counted per full UTC hour. The window is the current hour and the 24 before it, so it covers
  24 to 25 hours and moves one hour at a time.
- **Time** is the Kafka record's timestamp, which is when the collector wrote it. Older than the window: not counted. In
  the future: counted as now.
- **Client IP:** the first of `client.address`, `http.client_ip` and `net.peer.ip` that is set. Ports are cut off, and the
  first entry of a list is used. Anything that is not an IP address is skipped.
- **Restart:** the counts are read back from `top-ips-state`, then the app continues where it stopped in `otlp-spans-ip`,
  which keeps 1 hour. Nothing is lost if the app is down for less than that.
- **Kafka lost its data:** the app exits, starts again, recreates the topics and counts from zero. The list needs 24 hours
  to be complete again.
- **Many IPs:** up to 1,000,000 distinct IPs are kept. Past that, those with the fewest requests are dropped, so "unique
  IPs" and "requests" are then too low. After a flood of many millions of made-up IPs, a restart can also forget older
  counts of real ones, because `top-ips-state` has a size limit.

Visitors can fake their address, and a request that passes through several apps counts more than once.

## Metrics

Pushed, all with `job="ip-agg-streams"` and `instance="ip-agg-streams"`:

| Metric | Labels | Meaning |
|---|---|---|
| `ip_agg_top_ip_requests` | `window`, `ip` | requests of one of the top 10 IPs |
| `ip_agg_unique_ips` | `window` | distinct IPs |
| `ip_agg_requests` | `window` | requests |
| `ip_agg_last_push_timestamp_seconds` | | time of the last push |

Scraped from `:8080/metrics`:

| Metric | Meaning |
|---|---|
| `ipagg_input_spans_total{result}` | spans: `counted`, `skipped_not_server`, `skipped_no_ip`, `skipped_bad_ip` |
| `ipagg_input_messages_failed_total` | messages that could not be decoded |
| `ipagg_records_outside_window_total` | requests older than the window |
| `ipagg_pushes_total{result}` | pushes: `pushed`, `partially_pushed`, `push_failed`, `no_endpoints` |
| `kafka_consumer_fetch_manager_records_lag_max{topic}` | messages not read yet |

`:8080/healthz` fails when the main loop has been stuck for 5 minutes.

## Settings

| Variable | Default | |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | required | comma-separated |
| `REMOTE_WRITE_URLS` | none | comma-separated, one per Prometheus replica. Without it the app counts but does not push |
| `WINDOW_LABEL` | `24h` | value of the `window` label. Change it to compare two versions in the same Prometheus |

## Run locally

```sh
docker compose up --build -d                        # Kafka, Prometheus and the app
docker compose run --rm loadgen                     # sends test traffic and prints the top 10 to expect
docker compose logs -f app                          # one line per push
docker compose down -v
```

The result is in Prometheus at http://localhost:9090 (query `ip_agg_top_ip_requests`) within a minute.
`docker compose run --rm loadgen -requests 600000 -rate 10000 -ips 400000` sends more.

The tests use the same Kafka and delete its topics, so stop the app first:

```sh
docker compose stop app
docker compose run --rm test
```

## When something is wrong

| You see | Likely cause |
|---|---|
| No data, log says `no_endpoints` | `REMOTE_WRITE_URLS` is empty |
| `push_failed` | no Prometheus can be reached, or its remote write receiver is off. The reason is in the log |
| Only `skipped_no_ip` grows | the spans carry none of the client IP attributes |
| No spans at all | the collector's copy is off (`collector.ipAggKafka` in otel-resources-helm) |
| `waiting for Kafka` | Kafka cannot be reached. The app keeps trying |
| `lost the input partitions` | a second copy of the app runs on the same Kafka |
| Counts dropped to zero | Kafka lost its data |
