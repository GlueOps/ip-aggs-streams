package io.glueops.ipagg.streams;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import io.glueops.ipagg.Spans;
import io.glueops.ipagg.config.IpAggProperties;
import io.glueops.ipagg.parse.OtlpSpanParser;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Restarts of the app once it has counted something, against a real broker. TopologyTestDriver cannot show these: it
 * gives every task a record context before init(), and a real StreamThread does not, so a processor that writes a
 * cached store from init() only fails here.
 */
class IpAggRestartTest {

    private static final String TOPIC = "otlp-spans-ip";
    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private final IpAggProperties props = new IpAggProperties(TOPIC, "otlp_proto", true,
            List.of("client.address", "http.client_ip", "net.peer.ip"), "test", 3,
            new IpAggProperties.Window(Duration.ofHours(24), Duration.ofHours(1), Duration.ofSeconds(60)),
            new IpAggProperties.RemoteWrite(List.of(), "ip-agg-streams", Duration.ofSeconds(1), 1, Map.of()));
    private final AtomicReference<Throwable> uncaught = new AtomicReference<>();
    private EmbeddedKafkaKraftBroker broker;
    private KafkaStreams streams;

    @BeforeEach
    void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 2, TOPIC);
        broker.afterPropertiesSet();
    }

    @AfterEach
    void stop() {
        if (streams != null) {
            streams.close(Duration.ofSeconds(10));
        }
        broker.destroy();
    }

    /** Container restart: the stores are still on the pod's disk (emptyDir). */
    @Test
    void restartsOnItsOwnStateAfterCounting(@TempDir Path stateDir) throws Exception {
        countThenRestart(stateDir, stateDir);
    }

    /** New pod or moved task: empty disk, the buckets come back from their changelog. */
    @Test
    void restartsFromTheChangelogAfterCounting(@TempDir Path first, @TempDir Path second) throws Exception {
        countThenRestart(first, second);
    }

    private void countThenRestart(Path stateBefore, Path stateAfter) throws Exception {
        start(stateBefore);
        produce(Spans.batch().server("11.0.0.1", "GET", "/", 100).server("11.0.0.2", "GET", "/", 50));
        Map<String, Long> counted = Map.of("11.0.0.1", 100L, "11.0.0.2", 50L);
        awaitTotals(counted);
        streams.close(Duration.ofSeconds(30)); // commits: the cache reaches the stores and the changelog

        start(stateAfter);
        awaitTotals(counted);

        produce(Spans.batch().server("11.0.0.2", "GET", "/", 60));
        awaitTotals(Map.of("11.0.0.1", 100L, "11.0.0.2", 110L));
    }

    private void start(Path stateDir) {
        StreamsBuilder builder = new StreamsBuilder();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        IpAggTopology.define(builder, props, new OtlpSpanParser(OtlpSpanParser.Format.OTLP_PROTO, true,
                props.ipAttributes(), registry), Clock.systemUTC(), registry);
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "ip-agg-restart-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        config.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
        config.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        config.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        config.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
        // the record cache is on, as in application.yaml
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 1024 * 1024);
        config.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");
        // A closed Streams client does not leave its group, so the restarted one waits for the old member's session to
        // expire: keep it at the broker's minimum instead of 45 s.
        config.put(StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG), 6000);
        config.put(StreamsConfig.consumerPrefix(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG), 1000);
        streams = new KafkaStreams(builder.build(), config);
        streams.setUncaughtExceptionHandler(e -> {
            uncaught.compareAndSet(null, e);
            return StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
        });
        streams.start();
    }

    private void produce(Spans batch) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        try (KafkaProducer<byte[], byte[]> producer =
                     new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer())) {
            producer.send(new ProducerRecord<>(TOPIC, batch.bytes()));
        }
    }

    /** Waits until the totals store, what WindowEmitter reads, holds exactly {@code expected}. */
    private void awaitTotals(Map<String, Long> expected) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        Map<String, Long> totals = Map.of();
        while (System.nanoTime() < deadline) {
            assertThat(uncaught.get()).as("stream thread failure").isNull();
            assertThat(streams.state()).isNotIn(KafkaStreams.State.ERROR, KafkaStreams.State.PENDING_ERROR);
            if (streams.state() == KafkaStreams.State.RUNNING) {
                totals = readTotals();
                if (totals.equals(expected)) {
                    return;
                }
            }
            Thread.sleep(200);
        }
        assertThat(totals).as("totals after %s (state %s)", TIMEOUT, streams.state()).isEqualTo(expected);
    }

    private Map<String, Long> readTotals() {
        Map<String, Long> totals = new HashMap<>();
        try {
            ReadOnlyKeyValueStore<String, Long> store = streams.store(StoreQueryParameters.fromNameAndType(
                    IpAggTopology.TOTALS, QueryableStoreTypes.keyValueStore()));
            try (KeyValueIterator<String, Long> it = store.all()) {
                it.forEachRemaining(kv -> totals.put(kv.key, kv.value));
            }
        } catch (RuntimeException e) {
            // the store is not queryable yet (rebalance, restoration): try again
        }
        return totals;
    }
}
