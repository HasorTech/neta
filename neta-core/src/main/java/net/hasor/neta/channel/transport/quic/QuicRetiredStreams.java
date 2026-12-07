/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.*;

/** Closed stream numbers by type. Every gap between runs contains an unretired stream. */
final class QuicRetiredStreams {
    private static final int                       FINAL_SIZE_HISTORY = 256;
    private final        List<TreeMap<Long, Long>> runs               = Arrays.asList(new TreeMap<>(), new TreeMap<>(), new TreeMap<>(), new TreeMap<>());
    private final        LinkedHashMap<Long, Long> finalSizes         = new LinkedHashMap<>();

    synchronized boolean contains(long id) {
        Map.Entry<Long, Long> run = this.runs.get((int) (id & 3)).floorEntry(id >>> 2);
        return run != null && run.getValue() >= (id >>> 2);
    }

    synchronized void add(long id, long finalSize) {
        TreeMap<Long, Long> ranges = this.runs.get((int) (id & 3));
        long number = id >>> 2;
        Map.Entry<Long, Long> lower = ranges.floorEntry(number);
        if (lower != null && lower.getValue() >= number) {
            return;
        }
        long first = lower != null && lower.getValue() + 1 == number ? lower.getKey() : number;
        Long upper = ranges.remove(number + 1);
        ranges.put(first, upper == null ? number : upper);
        if (finalSize >= 0) {
            this.finalSizes.put(id, finalSize);
            if (this.finalSizes.size() > FINAL_SIZE_HISTORY) {
                this.finalSizes.remove(this.finalSizes.keySet().iterator().next());
            }
        }
    }

    synchronized boolean matchesFinalSize(long id, long end, boolean fin) {
        Long size = this.finalSizes.get(id);
        return size == null || (fin ? end == size : end <= size);
    }

    synchronized int retainedRangeCount(long streamId) {
        return this.runs.get((int) (streamId & 3)).size();
    }

    synchronized void clear() {
        this.runs.forEach(Map::clear);
        this.finalSizes.clear();
    }
}
