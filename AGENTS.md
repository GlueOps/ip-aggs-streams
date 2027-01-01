# ip-agg-streams

Counts requests per client IP over the last 24 hours from the spans in Kafka and remote-writes the top 10 to Prometheus.
One Go program, one pod per cluster, deployed by k8s-monitoring-helm (`ip_agg_streams`). [README.md](README.md) explains how
it works.

| File | What it does |
|---|---|
| `main.go` | environment, HTTP endpoints, start and stop |
| `kafka.go` | topics and their limits, restore, main loop, saving |
| `parse.go` | OTLP message to requests per IP; checks the IPs |
| `count.go` | counts per IP per hour, top 10, limit on distinct IPs, format of the saved counts |
| `push.go` | series, remote write encoding and sending |
| `metrics.go` | health metrics |
| `loadgen/` | test traffic with a known top 10; not part of the image |

## Test

```sh
docker compose stop app        # if it runs: the tests delete its topics
docker compose run --rm test   # format, vet, unit tests and a run against a real Kafka
docker compose down            # afterwards; add -v to drop the Go cache
```

## Rules

- The metric names and labels are used by the dashboards in grafana-dashboards-helm. Do not rename them.
- Client IPs never go into logs or into the labels of the scraped metrics.
- Clients control the IP text and how many distinct IPs there are. Validate the first, limit the second.
- The topics share a disk with Tempo's traces. When a topic limit in `kafka.go` changes, update the sum in
  k8s-monitoring-helm's `values.yaml` (`tempo.kafka`).
- Releases: [Conventional Commits](https://www.conventionalcommits.org/) on `main` update the release-please PR; merging
  it tags `vX.Y.Z`, which publishes the image. Every branch push publishes a test image, deleted after a few days.
  Releases are immutable: fix a bad one with a new release.

## Decisions

- **One pod.** The work is small and the broker is a single pod too. Several pods would need an extra topic that sorts
  the requests by IP. While the pod is down the list is out of date; it catches up from Kafka.
- **Any Kafka error ends the process.** The next start waits for Kafka, sets up the topics and restores the counts, so
  there is one recovery path.
- **No retries for Prometheus.** The next push, a minute later, sends the full list again.
- **At-least-once.** A crash during a save can count up to 30 seconds twice. Good enough for a top 10.
- **Counts start from zero when the broker loses its data.** The broker has no persistent disk.
- **Constants over settings** for the window, the intervals, the topics and the top 10.
- **No page or API that lists the IPs.** The list is in Prometheus.
