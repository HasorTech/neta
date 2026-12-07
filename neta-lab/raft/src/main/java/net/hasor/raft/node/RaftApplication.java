/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import net.hasor.cobble.function.EConsumer;
import net.hasor.cobble.function.ESupplier;
import net.hasor.cobble.logging.Logger;
import net.hasor.raft.model.RaftApplied;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.storage.RaftLogEntryRecord;
import net.hasor.raft.storage.RaftSnapshotRecord;
import net.hasor.raft.storage.RaftStore;

/** Applies committed entries in log order and coordinates snapshots of the local application state. */
public final class RaftApplication implements AutoCloseable {
    private static final Logger                                             LOGGER                     = Logger.getLogger(RaftApplication.class);
    private static final long                                               MAX_SNAPSHOT_JITTER_NANOS  = TimeUnit.SECONDS.toNanos(5);
    private static final long                                               SNAPSHOT_RETRY_DELAY_NANOS = TimeUnit.SECONDS.toNanos(30);
    private final        EConsumer<RaftApplied, Exception>                  applyCommand;
    private final        ESupplier<ESupplier<byte[], Exception>, Exception> captureSnapshot;
    private final        EConsumer<RaftSnapshotRecord, Exception>           installSnapshot;
    private final        Runnable                                           release;
    private final        Consumer<RaftApplied>                              listener;
    private final        long                                               snapshotIntervalNanos;
    private final        long                                               snapshotLogBytes;

    private long applied;
    private long appliedLogBytes;
    private long nextSnapshotCheckNanos;
    private long snapshotRetryAfterNanos;

    public RaftApplication(RaftKeyValueStore keyValues, Consumer<RaftApplied> appliedListener, int snapshotIntervalMillis, long snapshotLogBytes) {
        this(command -> keyValues.apply(command.index(), command.command()), keyValues::captureSnapshot, snapshot -> keyValues.restore(snapshot.index(), snapshot.data()), keyValues::close, appliedListener, snapshotIntervalMillis, snapshotLogBytes);
    }

    public RaftApplication(EConsumer<RaftApplied, Exception> applyCommand, ESupplier<ESupplier<byte[], Exception>, Exception> captureSnapshot, EConsumer<byte[], Exception> restoreSnapshot, Consumer<RaftApplied> listener, int snapshotIntervalMillis, long snapshotLogBytes) {
        this(applyCommand, captureSnapshot, snapshot -> restoreSnapshot.eAccept(snapshot.data()), () -> {
        }, listener, snapshotIntervalMillis, snapshotLogBytes);
    }

    private RaftApplication(EConsumer<RaftApplied, Exception> applyCommand, ESupplier<ESupplier<byte[], Exception>, Exception> captureSnapshot, EConsumer<RaftSnapshotRecord, Exception> installSnapshot, Runnable release, Consumer<RaftApplied> listener, int snapshotIntervalMillis, long snapshotLogBytes) {
        this.applyCommand = applyCommand;
        this.captureSnapshot = captureSnapshot;
        this.installSnapshot = installSnapshot;
        this.release = release;
        this.listener = Objects.requireNonNull(listener, "appliedListener");
        this.snapshotIntervalNanos = TimeUnit.MILLISECONDS.toNanos(snapshotIntervalMillis);
        this.snapshotLogBytes = snapshotLogBytes;
    }

    ESupplier<byte[], Exception> captureSnapshot() throws Exception {
        return captureSnapshot.eGet();
    }

    boolean automaticSnapshotDue() {
        if (snapshotIntervalNanos == 0 && snapshotLogBytes == 0) {
            return false;
        }

        long now = System.nanoTime();
        boolean intervalElapsed = snapshotIntervalNanos > 0 && now - nextSnapshotCheckNanos >= 0;
        if (intervalElapsed) {
            scheduleSnapshotCheck(now);
        }

        boolean thresholdReached = snapshotLogBytes > 0 && appliedLogBytes >= snapshotLogBytes;
        return appliedLogBytes > 0 && (intervalElapsed || thresholdReached) && now - snapshotRetryAfterNanos >= 0;
    }

    void snapshotTooLarge() {
        snapshotRetryAfterNanos = System.nanoTime() + SNAPSHOT_RETRY_DELAY_NANOS;
        LOGGER.warn("Raft snapshot exceeds " + RaftConstants.MAX_SNAPSHOT + " bytes");
    }

    private void scheduleSnapshotCheck(long now) {
        // Offset periodic checkpoints so voters are less likely to rewrite their WALs together.
        long jitterLimit = Math.min(snapshotIntervalNanos / 10, MAX_SNAPSHOT_JITTER_NANOS);
        nextSnapshotCheckNanos = now + snapshotIntervalNanos + ThreadLocalRandom.current().nextLong(jitterLimit + 1);
    }

    void snapshotCompleted(long compactedBytes) {
        appliedLogBytes -= compactedBytes;
        long now = System.nanoTime();
        scheduleSnapshotCheck(now);
        snapshotRetryAfterNanos = now;
    }

    long appliedLogBytes() {
        return appliedLogBytes;
    }

    public void recover(RaftStore store, LongConsumer onAppliedIndex) throws Exception {
        if (store.log().snapshot().index() > 0) {
            restoreSnapshot(store.log().snapshot());
        }
        applyCommitted(store, onAppliedIndex);
        long now = System.nanoTime();
        scheduleSnapshotCheck(now);
        snapshotRetryAfterNanos = now;
    }

    public void applyCommitted(RaftStore store, LongConsumer onAppliedIndex) throws Exception {
        while (applied < store.commit()) {
            long index = applied + 1;
            RaftLogEntryRecord entry = store.log().entry(index);
            byte[] command = entry.command();
            RaftApplied event = command == null ? null : new RaftApplied(index, entry.term(), command);
            if (event != null) {
                applyCommand.eAccept(event);
            }

            applied = index;
            appliedLogBytes += entry.encodedSize();
            if (event != null) {
                notifyApplied(event);
            }
            onAppliedIndex.accept(index);
        }
    }

    public void restoreSnapshot(RaftSnapshotRecord snapshot) throws Exception {
        installSnapshot.eAccept(snapshot);
        applied = snapshot.index();
        snapshotCompleted(appliedLogBytes);
        notifyApplied(new RaftApplied(applied, snapshot.term(), null));
    }

    long appliedIndex() {
        return applied;
    }

    @Override
    public void close() {
        release.run();
    }

    private void notifyApplied(RaftApplied event) {
        try {
            listener.accept(event);
        } catch (RuntimeException failure) {
            LOGGER.warn("Raft application listener failed", failure);
        }
    }

}
