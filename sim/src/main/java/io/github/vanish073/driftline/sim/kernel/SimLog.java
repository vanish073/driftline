package io.github.vanish073.driftline.sim.kernel;

import io.github.vanish073.driftline.core.event.EventEnvelope;
import io.github.vanish073.driftline.core.matcher.LogRecord;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.function.LongSupplier;

/** Kafka in the simulator (DESIGN §3.2, §11.3): partitions of records with offsets. Appends are durable. */
public final class SimLog {

    private final TreeMap<Integer, List<LogRecord>> partitions = new TreeMap<>();
    /** The virtual time of each append, by partition and offset (D104). */
    private final TreeMap<Integer, List<Long>> appendedAt = new TreeMap<>();
    private final LongSupplier clock;

    /** A log whose appends are all stamped at time 0 (tests that never ask when a record came). */
    public SimLog(int partitionCount) {
        this(partitionCount, () -> 0L);
    }

    /** A log that stamps each append with {@code clock}, the scheduler's virtual time. */
    public SimLog(int partitionCount, LongSupplier clock) {
        this.clock = clock;
        for (int p = 0; p < partitionCount; p++) {
            partitions.put(p, new ArrayList<>());
            appendedAt.put(p, new ArrayList<>());
        }
    }

    public LogRecord append(EventEnvelope envelope) {
        List<LogRecord> records = partition(envelope.partition());
        LogRecord record = new LogRecord(envelope.partition(), records.size(), envelope);
        records.add(record);
        appendedAt.get(envelope.partition()).add(clock.getAsLong());
        return record;
    }

    /** Up to {@code max} records of {@code partition} starting at {@code fromOffset}. */
    public List<LogRecord> read(int partition, long fromOffset, int max) {
        List<LogRecord> records = partition(partition);
        int from = Math.toIntExact(Math.min(fromOffset, records.size()));
        int to = Math.min(records.size(), from + max);
        return List.copyOf(records.subList(from, to));
    }

    public long endOffset(int partition) {
        return partition(partition).size();
    }

    /**
     * One past the highest offset of {@code partition} appended before {@code millis}: how far a consumer must have got
     * to have processed everything that was on the log by then (D104). 0 if nothing was.
     */
    public long endOffsetBefore(int partition, long millis) {
        partition(partition);
        List<Long> times = appendedAt.get(partition);
        for (int offset = times.size() - 1; offset >= 0; offset--) {
            if (times.get(offset) < millis) {
                return offset + 1L;
            }
        }
        return 0;
    }

    public int partitionCount() {
        return partitions.size();
    }

    private List<LogRecord> partition(int partition) {
        List<LogRecord> records = partitions.get(partition);
        if (records == null) {
            throw new IllegalArgumentException("no partition " + partition);
        }
        return records;
    }
}
