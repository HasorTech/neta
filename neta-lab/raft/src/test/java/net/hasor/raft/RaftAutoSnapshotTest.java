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
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.raft.storage.RaftLogEntryRecord;
import net.hasor.raft.storage.RaftStorageIdentityRecord;
import net.hasor.raft.storage.RaftStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static net.hasor.raft.RaftTcpTest.await;
import static net.hasor.raft.RaftTestCluster.NODE_1;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class RaftAutoSnapshotTest {
    @TempDir
    Path directory;

    @Test
    void timerCompactsOnAnIdleFollower() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            cluster.configs.replaceAll((id, config) -> config.withAutoSnapshot(0, 0));
            cluster.startAll();
            String leader = cluster.leader();
            String follower = cluster.configs.keySet().stream().filter(id -> !id.equals(leader)).findFirst().orElseThrow();
            long index = cluster.submit(leader, new byte[] { 41 });
            cluster.awaitApplied(index, follower);
            cluster.stop(follower);

            RaftConfig config = cluster.configs.get(follower).withAutoSnapshot(250, 0);
            cluster.configs.put(follower, config);
            cluster.start(follower);

            RaftTestMachine machine = cluster.machines.get(follower);
            await(() -> machine.snapshots() == 1 ? true : null);
            Thread.sleep(650);
            assertEquals(1, machine.snapshots());
            assertEquals(0, cluster.machines.get(leader).snapshots());
            cluster.stop(follower);

            try (var store = openStore(config)) {
                assertEquals(index, store.log().snapshot().index());
                assertEquals(index, store.log().lastIndex());
            }
        }
    }

    @Test
    void appliedLogBytesTriggerCompactionWithTimerDisabled() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 1)) {
            RaftConfig config = cluster.configs.get(NODE_1).withAutoSnapshot(0, 256);
            cluster.configs.put(NODE_1, config);
            cluster.start(NODE_1);
            cluster.leader();
            RaftTestMachine machine = cluster.machines.get(NODE_1);
            long first = cluster.submit(NODE_1, new byte[96]);
            cluster.submit(NODE_1, new byte[96]);
            Thread.sleep(100);
            assertEquals(0, machine.snapshots());

            byte[] last = new byte[96];
            last[0] = 7;
            long index = cluster.submit(NODE_1, last);
            await(() -> machine.snapshots() == 1 ? true : null);
            cluster.stop(NODE_1);

            try (var store = openStore(config)) {
                assertEquals(index, store.log().snapshot().index());
                assertEquals(index, store.log().lastIndex());
            }
            cluster.start(NODE_1);
            var recovered = cluster.machines.get(NODE_1);
            assertEquals(1, recovered.restores());
            assertArrayEquals(new byte[96], recovered.command(first));
            assertArrayEquals(last, recovered.command(index));
        }
    }

    @Test
    void replayCountsOnlyAppliedEntriesAndPreservesUncommittedSuffix() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            RaftConfig config = cluster.configs.get(NODE_1).withAutoSnapshot(0, 256);
            cluster.configs.put(NODE_1, config);
            byte[] suffix = new byte[512];
            suffix[0] = 9;
            try (var store = openStore(config)) {
                store.saveTerm(1, NODE_1);
                store.splice(1, List.of(new RaftLogEntryRecord(1, new byte[] { 3 }), new RaftLogEntryRecord(1, suffix)), 1);
            }

            cluster.start(NODE_1);
            Thread.sleep(100);
            assertEquals(0, cluster.machines.get(NODE_1).snapshots());
            cluster.stop(NODE_1);

            config = config.withAutoSnapshot(0, 13);
            cluster.configs.put(NODE_1, config);
            cluster.start(NODE_1);
            await(() -> cluster.machines.get(NODE_1).snapshots() == 1 ? true : null);
            cluster.stop(NODE_1);

            try (var store = openStore(config)) {
                assertEquals(1, store.log().snapshot().index());
                assertEquals(1, store.commit());
                assertEquals(2, store.log().lastIndex());
                assertArrayEquals(suffix, store.log().entry(2).command());
            }
        }
    }

    @Test
    void oversizedAutomaticSnapshotBacksOffAndManualSnapshotStillWorks() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 1)) {
            RaftConfig config = cluster.configs.get(NODE_1).withAutoSnapshot(0, 32);
            assertThrows(IllegalArgumentException.class, () -> config.withAutoSnapshot(-1, 0));
            assertThrows(IllegalArgumentException.class, () -> config.withAutoSnapshot(0, -1));
            cluster.configs.put(NODE_1, config);
            cluster.start(NODE_1);
            cluster.leader();

            RaftTestMachine machine = cluster.machines.get(NODE_1);
            machine.makeSnapshotOversize(true);
            cluster.submit(NODE_1, new byte[32]);
            await(() -> machine.snapshots() > 0 ? true : null);
            long index = cluster.submit(NODE_1, new byte[32]);
            Thread.sleep(100);
            assertEquals(1, machine.snapshots());

            machine.makeSnapshotOversize(false);
            assertEquals(index, cluster.nodes.get(NODE_1).takeSnapshot().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void slowSnapshotEncodingLeavesHeartbeatsAndAppendsRunning() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            cluster.configs.replaceAll((id, config) -> config.withAutoSnapshot(0, 0));
            cluster.startAll();
            String leader = cluster.leader();
            RaftNode node = cluster.nodes.get(leader);
            long term = node.leadership().term();
            long index = cluster.submit(leader, new byte[] { 12 });
            cluster.awaitApplied(index, cluster.configs.keySet().toArray(String[]::new));

            var started = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            cluster.machines.get(leader).pauseSnapshotEncoding(started, release);
            var snapshot = node.takeSnapshot();
            long tail;
            try {
                assertTrue(started.await(5, TimeUnit.SECONDS));
                tail = cluster.submit(leader, new byte[] { 34 });
                cluster.awaitApplied(tail, cluster.configs.keySet().toArray(String[]::new));
                Thread.sleep(1750);
                assertFalse(snapshot.isDone());
                assertEquals(leader, cluster.leader());
                for (RaftNode member : cluster.nodes.values()) {
                    assertEquals(term, member.leadership().term());
                }
            } finally {
                release.countDown();
            }

            assertEquals(index, snapshot.get(5, TimeUnit.SECONDS));
            cluster.stop(leader);
            try (var recovered = openStore(cluster.configs.get(leader))) {
                assertEquals(index, recovered.log().snapshot().index());
                assertEquals(tail, recovered.commit());
                assertArrayEquals(new byte[] { 34 }, recovered.log().entry(tail).command());
            }
        }
    }

    private static RaftStore openStore(RaftConfig config) throws IOException {
        return new RaftStore(new RaftStorageIdentityRecord(config.clusterId(), config.nodeId(), config.voters().keySet()), config.directory());
    }
}
