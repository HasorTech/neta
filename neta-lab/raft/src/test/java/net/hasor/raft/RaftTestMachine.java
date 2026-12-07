/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.*;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.function.ESupplier;
import net.hasor.raft.model.RaftApplied;
import net.hasor.raft.model.RaftAppliedKind;
import net.hasor.raft.model.RaftLeadership;
import net.hasor.raft.model.RaftRole;
import static org.junit.jupiter.api.Assertions.*;

final class RaftTestMachine implements RaftCommandHandler {
    private final Map<Long, byte[]>    values        = new LinkedHashMap<>();
    private final List<RaftApplied>    notifications = new ArrayList<>();
    private final List<RaftLeadership> leadership    = new CopyOnWriteArrayList<>();
    private       int                  restored;
    private       int                  snapshots;
    private       boolean              oversizeSnapshot;
    private       CountDownLatch       encodingStarted;
    private       CountDownLatch       finishEncoding;

    synchronized void afterApplied(RaftApplied applied) {
        if (applied.kind() == RaftAppliedKind.COMMAND) {
            assertArrayEquals(values.get(applied.index()), applied.command());
        } else {
            assertTrue(restored > 0);
            assertNull(applied.command());
        }
        assertTrue(notifications.isEmpty() || notifications.get(notifications.size() - 1).index() < applied.index());
        notifications.add(applied);
    }

    synchronized List<Long> eventIndices() {
        return notifications.stream().map(RaftApplied::index).toList();
    }

    synchronized List<RaftAppliedKind> eventKinds() {
        return notifications.stream().map(RaftApplied::kind).toList();
    }

    synchronized RaftApplied event(long index) {
        return notifications.stream().filter(event -> event.index() == index).findFirst().orElseThrow();
    }

    void onLeadership(RaftLeadership status) {
        leadership.add(status);
    }

    List<RaftRole> roles() {
        return leadership.stream().map(RaftLeadership::role).toList();
    }

    List<Long> leadershipTerms() {
        return leadership.stream().map(RaftLeadership::term).toList();
    }

    @Override
    public synchronized void apply(long index, byte[] command) {
        assertTrue(values.isEmpty() || index > indices().get(values.size() - 1));
        values.put(index, command);
    }

    synchronized void makeSnapshotOversize(boolean value) {
        oversizeSnapshot = value;
    }

    @Override
    public synchronized byte[] snapshot() throws IOException {
        snapshots++;
        return oversizeSnapshot ? new byte[RaftNode.MAX_SNAPSHOT_BYTES + 1] : encode(values);
    }

    synchronized int snapshots() {
        return snapshots;
    }

    synchronized void pauseSnapshotEncoding(CountDownLatch started, CountDownLatch released) {
        this.encodingStarted = started;
        this.finishEncoding = released;
    }

    @Override
    public synchronized ESupplier<byte[], Exception> prepareSnapshot() throws Exception {
        if (encodingStarted == null) {
            return RaftCommandHandler.super.prepareSnapshot();
        }

        byte[] captured = snapshot();
        CountDownLatch started = encodingStarted;
        CountDownLatch released = finishEncoding;
        return () -> {
            started.countDown();
            assertTrue(released.await(10, TimeUnit.SECONDS));
            return captured;
        };
    }

    static byte[] encode(Map<Long, byte[]> values) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(values.size());
            for (Map.Entry<Long, byte[]> entry : values.entrySet()) {
                out.writeLong(entry.getKey());
                out.writeInt(entry.getValue().length);
                out.write(entry.getValue());
            }
        }
        return bytes.toByteArray();
    }

    @Override
    public synchronized void restore(byte[] snapshot) throws IOException {
        values.clear();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(snapshot))) {
            int count = in.readInt();
            for (int i = 0; i < count; i++) {
                values.put(in.readLong(), in.readNBytes(in.readInt()));
            }
            assertEquals(0, in.available());
        }
        restored++;
    }

    synchronized int restores() {
        return restored;
    }

    synchronized List<Long> indices() {
        return List.copyOf(values.keySet());
    }

    synchronized byte[] command(long index) {
        return values.get(index);
    }
}
