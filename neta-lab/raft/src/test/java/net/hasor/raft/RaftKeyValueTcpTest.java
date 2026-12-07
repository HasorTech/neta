/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.model.RaftWatchEvent;
import net.hasor.raft.model.RaftWatchKind;
import net.hasor.raft.node.RaftKeyValueStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static net.hasor.raft.RaftTestCluster.*;
import static org.junit.jupiter.api.Assertions.*;

class RaftKeyValueTcpTest {
    private static final String KEY = "配置/timeout";

    @TempDir
    Path directory;

    @Test
    void watchDeliversInitialValueAndOnlyActualChangesForTheRequestedKey() throws Exception {
        var events = new LinkedBlockingQueue<RaftWatchEvent>();
        RaftWatchListener listener = events::add;
        try (var cluster = new RaftTestCluster(directory, 1)) {
            var applied = new AtomicLong();
            cluster.configs.get(NODE_1).onApplied(event -> applied.set(event.index()));
            RaftNode node = start(cluster, NODE_1);
            cluster.leader();

            try (var watch = get(node.watch(KEY, listener))) {
                RaftWatchEvent initial = event(events, RaftWatchKind.INITIAL);
                assertTrue(initial.value().isEmpty());
                byte[] value = { 7 };
                Future<Long> put = node.put(KEY, value);
                value[0] = 0;
                long revision = get(put);
                RaftWatchEvent updated = event(events, RaftWatchKind.PUT);
                assertEquals(revision, updated.revision());
                assertEquals(revision, applied.get());
                assertTrue(revision > initial.revision());
                updated.value().orElseThrow()[0] = 0;
                get(node.get(KEY)).orElseThrow()[0] = 0;
                assertArrayEquals(new byte[] { 7 }, get(node.get(KEY)).orElseThrow());

                get(node.put(KEY, new byte[] { 7 }));
                get(node.put("another-key", new byte[] { 1 }));
                assertNull(events.poll());

                long deleted = get(node.delete(KEY));
                RaftWatchEvent removed = event(events, RaftWatchKind.DELETE);
                assertEquals(deleted, removed.revision());
                assertTrue(removed.value().isEmpty());
                assertTrue(get(node.get(KEY)).isEmpty());
                get(node.delete(KEY));
                assertNull(events.poll());
            }

            get(node.put(KEY, new byte[0]));
            assertArrayEquals(new byte[0], get(node.get(KEY)).orElseThrow());
            assertNull(events.poll());
            assertInstanceOf(IllegalArgumentException.class, failure(node.put(KEY, new byte[RaftConstants.MAX_COMMAND])));
            assertInstanceOf(IllegalArgumentException.class, failure(node.get("")));
            assertInstanceOf(IllegalStateException.class, failure(node.submit(new byte[] { 1 })));

            get(node.takeSnapshot());
            cluster.stop(NODE_1);
            RaftNode reopened = start(cluster, NODE_1);
            cluster.leader();
            assertArrayEquals(new byte[0], get(reopened.get(KEY)).orElseThrow());
        }
    }

    @Test
    void followerWatchTracksReplicationAndACompactedStateSurvivesCatchUp() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            start(cluster, NODE_1);
            start(cluster, NODE_2);
            start(cluster, NODE_3);
            String leaderId = cluster.leader();
            RaftNode leader = cluster.nodes.get(leaderId);
            String followerId = cluster.nodes.keySet().stream().filter(id -> !id.equals(leaderId)).findFirst().orElseThrow();
            RaftNode follower = cluster.nodes.get(followerId);
            var followerEvents = new LinkedBlockingQueue<RaftWatchEvent>();
            try (var watch = get(follower.watch(KEY, followerEvents::add))) {
                assertTrue(event(followerEvents, RaftWatchKind.INITIAL).value().isEmpty());
                long version = get(leader.put(KEY, new byte[] { 11 }));
                RaftWatchEvent applied = event(followerEvents, RaftWatchKind.PUT);
                assertEquals(version, applied.revision());
                assertArrayEquals(new byte[] { 11 }, applied.value().orElseThrow());
                assertInstanceOf(RaftNotLeaderException.class, failure(follower.get(KEY)));
            }

            cluster.stop(followerId);
            byte[] largeValue = new byte[RaftConstants.SNAPSHOT_CHUNK + 1];
            Arrays.fill(largeValue, (byte) 42);
            long compacted = get(leader.put(KEY, largeValue));
            assertEquals(compacted, get(leader.takeSnapshot()));

            RaftNode returning = start(cluster, followerId);
            var caughtUp = new LinkedBlockingQueue<RaftWatchEvent>();
            try (var watch = get(returning.watch(KEY, caughtUp::add))) {
                RaftWatchEvent initial = event(caughtUp, RaftWatchKind.INITIAL);
                RaftWatchEvent restored = initial.revision() < compacted ? event(caughtUp, RaftWatchKind.SNAPSHOT) : initial;
                assertEquals(compacted, restored.revision());
                assertArrayEquals(largeValue, restored.value().orElseThrow());
                long deleted = get(leader.delete(KEY));
                assertEquals(deleted, event(caughtUp, RaftWatchKind.DELETE).revision());
                assertTrue(get(leader.get(KEY)).isEmpty());
            }

            for (String id : List.copyOf(cluster.nodes.keySet())) {
                if (!id.equals(leaderId)) {
                    cluster.stop(id);
                }
            }
            assertInstanceOf(RaftNotLeaderException.class, failure(leader.get(KEY)));
        }
    }

    @Test
    void cancellingAWriteFutureOnlyCancelsTheWait() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 1)) {
            RaftNode node = start(cluster, NODE_1);
            cluster.leader();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var registration = node.watch("gate", event -> {
                entered.countDown();
                try {
                    release.await(8, TimeUnit.SECONDS);
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                }
            });

            try {
                assertTrue(entered.await(8, TimeUnit.SECONDS));
                var write = node.put(KEY, new byte[] { 3 });
                assertTrue(write.cancel(false));
                assertTrue(write.isCancelled());
            } finally {
                release.countDown();
            }
            try (var watch = get(registration)) {
                assertArrayEquals(new byte[] { 3 }, get(node.get(KEY)).orElseThrow());
            }
        }
    }

    @Test
    void restoringASnapshotReportsAbsenceToAnExistingWatch() throws Exception {
        var store = new RaftKeyValueStore();
        var source = new RaftKeyValueStore();
        var events = new LinkedBlockingQueue<RaftWatchEvent>();
        store.apply(1, RaftKeyValueStore.putCommand(KEY, new byte[] { 8 }));
        try (var watch = store.watch(1, KEY, events::add)) {
            assertArrayEquals(new byte[] { 8 }, event(events, RaftWatchKind.INITIAL).value().orElseThrow());
            store.restore(5, source.snapshot());
            RaftWatchEvent restored = event(events, RaftWatchKind.SNAPSHOT);
            assertEquals(5, restored.revision());
            assertTrue(restored.value().isEmpty());
            assertTrue(store.get(KEY).isEmpty());
        }
    }

    private static RaftNode start(RaftTestCluster cluster, String nodeId) throws IOException {
        RaftNode node = cluster.configs.get(nodeId).build();
        cluster.nodes.put(nodeId, node);
        return node;
    }

    private static RaftWatchEvent event(LinkedBlockingQueue<RaftWatchEvent> events, RaftWatchKind kind) throws InterruptedException {
        RaftWatchEvent event = events.poll(8, TimeUnit.SECONDS);
        assertNotNull(event, "Expected watch event " + kind);
        assertEquals(KEY, event.key());
        assertEquals(kind, event.kind());
        return event;
    }

    private static <T> T get(Future<T> future) throws Exception {
        return future.get(8, TimeUnit.SECONDS);
    }

    private static Throwable failure(Future<?> future) {
        return assertThrows(ExecutionException.class, () -> get(future)).getCause();
    }
}
