/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.List;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;

/**
 * The SND input of a pipeline node. Producers append complete batches without
 * touching the worker's cursor. Both sides consume the same message slots.
 */
final class SendInput extends ProtoQueue<Object> {
    private          Batch first;
    private          Batch last;
    private volatile int   staged;

    SendInput(int capacity) {
        super(capacity);
    }

    @Override
    public int slotSize() {
        return Math.max(0, super.slotSize() - this.staged);
    }

    synchronized boolean stage(Batch batch, long sequence) {
        int count = batch.size();
        if (count > slotSize()) {
            return false;
        }
        this.staged += count;
        batch.sequence = sequence;
        if (this.last == null) {
            this.first = batch;
        } else {
            this.last.next = batch;
        }
        this.last = batch;
        return true;
    }

    // Publish exactly one batch per traversal so each Future covers its own writes.
    synchronized Batch take(long sequence, boolean publish) {
        Batch batch = this.first;
        if (batch == null || batch.sequence != sequence) {
            return null;
        }
        this.first = batch.next;
        batch.next = null;
        if (this.first == null) {
            this.last = null;
        }
        this.staged -= batch.size();
        if (publish && !batch.raw && batch.data != null) {
            if (!super.offerMessage(batch.data)) {
                throw new IllegalStateException("Lost reserved send slots");
            }
            batch.data = null;
        }
        return batch;
    }

    // Named application sends can share this input with the next encoder.
    @Override
    public synchronized boolean offerMessage(Object[] values) {
        return super.offerMessage(values);
    }

    @Override
    public synchronized boolean offerMessage(Object value) {
        return super.offerMessage(value);
    }

    @Override
    public synchronized boolean offerMessage(List<Object> values) {
        return super.offerMessage(values);
    }

    @Override
    public synchronized boolean offerMessage(ProtoRcvQueue<Object> values) {
        return super.offerMessage(values);
    }

    static final class Batch {
        Object[] data;
        final   String             stackName;
        final   Future<NetChannel> future;
        final   boolean            raw;
        private long               sequence;
        private Batch              next;

        Batch(Object[] data, String stackName, Future<NetChannel> future, boolean raw) {
            this.data = data;
            this.stackName = stackName;
            this.future = future;
            this.raw = raw;
        }

        int size() {
            return this.data == null ? 0 : this.data.length;
        }
    }
}
