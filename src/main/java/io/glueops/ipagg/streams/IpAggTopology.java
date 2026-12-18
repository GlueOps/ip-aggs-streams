package io.glueops.ipagg.streams;

import java.time.Clock;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.Stores;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.glueops.ipagg.config.IpAggProperties;
import io.glueops.ipagg.parse.OtlpSpanParser;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * <pre>
 * input spans -> parse: (ip, count) per message
 *   -> repartition "by-ip" (key = IP, so each IP is counted on exactly one partition and pod)
 *   -> rolling window counter: per-bucket counts "ip-bucket-counts" + running totals "ip-window-counts"
 * </pre>
 * Per pod, the totals store holds the exact request count over the window of every IP of that pod: the table behind
 * {@code SELECT ip, count(*) ... WHERE ts > now() - 24h GROUP BY ip ORDER BY count DESC}.
 * {@link io.glueops.ipagg.emit.WindowEmitter} reads it.
 */
@Configuration
public class IpAggTopology {

    public static final String BUCKETS = "ip-bucket-counts";
    public static final String TOTALS = "ip-window-counts";
    public static final String REPARTITION = "by-ip";

    @Bean
    OtlpSpanParser otlpSpanParser(IpAggProperties props, MeterRegistry registry) {
        return new OtlpSpanParser(OtlpSpanParser.Format.of(props.inputFormat()), props.serverSpansOnly(),
                props.ipAttributes(), registry);
    }

    @Bean
    KStream<byte[], byte[]> ipAggStream(StreamsBuilder builder, IpAggProperties props, OtlpSpanParser parser,
                                        Clock clock, MeterRegistry registry) {
        return define(builder, props, parser, clock, registry);
    }

    public static KStream<byte[], byte[]> define(StreamsBuilder builder, IpAggProperties props, OtlpSpanParser parser,
                                                 Clock clock, MeterRegistry registry) {
        IpAggProperties.Window window = props.window();
        Counter outsideWindow = Counter.builder("ipagg.records.outside_window")
                .description("Requests not counted because their timestamp is older than the window").register(registry);
        builder.addStateStore(Stores.windowStoreBuilder(
                        Stores.persistentWindowStore(BUCKETS, window.retention(), window.bucket(), false),
                        Serdes.String(), Serdes.Long())
                .withCachingEnabled());
        // No record cache on the totals: RollingCounter.init() rebuilds them, and a write to a cached store needs the
        // context of a record, which init() does not have (NPE, "failed to initialize processor", on every start once
        // the buckets hold counts). Not changelogged either, so the cache only saved RocksDB writes.
        builder.addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(TOTALS),
                        Serdes.String(), Serdes.Long())
                .withCachingDisabled()
                .withLoggingDisabled());

        KStream<byte[], byte[]> input = builder.stream(props.inputTopic(),
                Consumed.with(Serdes.ByteArray(), Serdes.ByteArray()).withName("spans"));
        input
                .flatMap((key, value) -> parser.parse(value), Named.as("parse-spans"))
                // The default partitioner hashes the key, which is the IP: all records of an IP meet on one partition.
                .repartition(Repartitioned.<String, Long>as(REPARTITION)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Long()))
                .process(() -> new RollingCounter(window, clock, outsideWindow), Named.as("count-rolling-window"),
                        BUCKETS, TOTALS);
        return input;
    }
}
