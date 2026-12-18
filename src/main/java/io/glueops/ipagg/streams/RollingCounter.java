package io.glueops.ipagg.streams;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.WindowStore;

import io.glueops.ipagg.config.IpAggProperties;
import io.micrometer.core.instrument.Counter;

/**
 * Counts requests per IP over a rolling window, for the IPs of one partition. Two stores:
 * <ul>
 *   <li>{@value IpAggTopology#BUCKETS} (window store, changelogged): (ip, bucket start) -> requests. The source of
 *   truth.</li>
 *   <li>{@value IpAggTopology#TOTALS} (key-value store, not changelogged): ip -> requests over the window's buckets,
 *   what the emitter reads. A record adds to both; when the window moves past a bucket, that bucket's counts are
 *   subtracted. It is rebuilt from the buckets whenever the task starts (restart, or a partition moved to this pod), so
 *   a crash in the middle of a subtraction cannot leave it off.</li>
 * </ul>
 * Time is the wall clock: the window is the last {@code size} before now. A record is counted into the bucket of its
 * timestamp; one older than the window is dropped, one from the future (client clock skew) goes into the current
 * bucket.
 */
public class RollingCounter implements Processor<String, Long, Void, Void> {

    static final Duration SLIDE_CHECK = Duration.ofSeconds(10);

    private final IpAggProperties.Window cfg;
    private final Clock clock;
    private final Counter outsideWindow;
    private WindowStore<String, Long> buckets;
    private KeyValueStore<String, Long> totals;
    /** Oldest bucket included in totals. */
    private long windowStart;

    public RollingCounter(IpAggProperties.Window cfg, Clock clock, Counter outsideWindow) {
        this.cfg = cfg;
        this.clock = clock;
        this.outsideWindow = outsideWindow;
    }

    /** Runs without a record context: it may only write stores that have no record cache (totals). */
    @Override
    public void init(ProcessorContext<Void, Void> context) {
        buckets = context.getStateStore(IpAggTopology.BUCKETS);
        totals = context.getStateStore(IpAggTopology.TOTALS);
        windowStart = rebuild(buckets, totals, cfg, clock.millis());
        context.schedule(SLIDE_CHECK, PunctuationType.WALL_CLOCK_TIME, t -> slide(clock.millis()));
    }

    @Override
    public void process(Record<String, Long> record) {
        long now = clock.millis();
        slide(now);
        long bucket = Math.min(cfg.bucketOf(record.timestamp()), cfg.bucketOf(now));
        if (bucket < windowStart) {
            outsideWindow.increment(record.value());
            return;
        }
        String ip = record.key();
        long n = record.value();
        Long inBucket = buckets.fetch(ip, bucket);
        buckets.put(ip, inBucket == null ? n : inBucket + n, bucket);
        Long total = totals.get(ip);
        totals.put(ip, total == null ? n : total + n);
    }

    /** Subtracts every bucket the window has moved past since the last call. */
    void slide(long now) {
        long start = cfg.startAt(now);
        long step = cfg.bucket().toMillis();
        for (; windowStart < start; windowStart += step) {
            Instant at = Instant.ofEpochMilli(windowStart);
            try (KeyValueIterator<Windowed<String>, Long> it = buckets.fetchAll(at, at)) {
                while (it.hasNext()) {
                    KeyValue<Windowed<String>, Long> kv = it.next();
                    Long total = totals.get(kv.key.key());
                    long left = (total == null ? 0 : total) - kv.value;
                    if (left > 0) {
                        totals.put(kv.key.key(), left);
                    } else {
                        totals.delete(kv.key.key());
                    }
                }
            }
        }
    }

    /** Empties totals and sums the window's buckets into it again; returns the window start. */
    static long rebuild(WindowStore<String, Long> buckets, KeyValueStore<String, Long> totals,
                        IpAggProperties.Window cfg, long now) {
        List<String> stale = new ArrayList<>();
        try (KeyValueIterator<String, Long> it = totals.all()) {
            it.forEachRemaining(kv -> stale.add(kv.key));
        }
        stale.forEach(totals::delete);
        long start = cfg.startAt(now);
        try (KeyValueIterator<Windowed<String>, Long> it =
                     buckets.fetchAll(Instant.ofEpochMilli(start), Instant.ofEpochMilli(cfg.bucketOf(now)))) {
            while (it.hasNext()) {
                KeyValue<Windowed<String>, Long> kv = it.next();
                Long total = totals.get(kv.key.key());
                totals.put(kv.key.key(), total == null ? kv.value : total + kv.value);
            }
        }
        return start;
    }
}
