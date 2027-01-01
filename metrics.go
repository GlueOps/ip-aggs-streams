package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// The dashboard in grafana-dashboards-helm queries these names and labels.
var (
	spans = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ipagg_input_spans_total", Help: "Spans read from the input topic, by outcome."}, []string{"result"})
	badMessages = promauto.NewCounter(prometheus.CounterOpts{
		Name: "ipagg_input_messages_failed_total", Help: "Kafka messages that could not be decoded."})
	outsideWindow = promauto.NewCounter(prometheus.CounterOpts{
		Name: "ipagg_records_outside_window_total", Help: "Requests not counted because they are older than the window."})
	pushes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ipagg_pushes_total", Help: "Pushes of the top IPs, by outcome."}, []string{"result"})
	// Named after the Java client's metric, which the dashboard's lag panel reads.
	lag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "kafka_consumer_fetch_manager_records_lag_max", Help: "Input messages not read yet, highest of all partitions."},
		[]string{"topic"})
)

func init() {
	for _, r := range []string{"counted", "skipped_not_server", "skipped_no_ip", "skipped_bad_ip"} {
		spans.WithLabelValues(r)
	}
	for _, r := range []string{"pushed", "partially_pushed", "push_failed", "no_endpoints"} {
		pushes.WithLabelValues(r)
	}
	lag.WithLabelValues(inputTopic)
}
