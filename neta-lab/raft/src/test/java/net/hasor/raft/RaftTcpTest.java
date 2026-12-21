/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.raft.model.RaftAppliedKind;
import net.hasor.raft.model.RaftConstants;
import net.hasor.raft.model.RaftRole;
import net.hasor.raft.storage.RaftLogEntryRecord;
import net.hasor.raft.storage.RaftStorageIdentityRecord;
import net.hasor.raft.storage.RaftStore;
import net.hasor.raft.transport.RaftProtocolCodec;
import net.hasor.raft.transport.model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static net.hasor.raft.RaftTestCluster.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class RaftTcpTest {
    @TempDir
    Path directory;

    private static RaftStore openStore(RaftConfig config) throws IOException {
        return new RaftStore(new RaftStorageIdentityRecord(config.clusterId(), config.nodeId(), config.voters().keySet()), config.directory());
    }

    @Test
    void offlineVoterRefusesConnectionsAndKeepsItsPortUntilClusterClose() throws Exception {
        InetSocketAddress endpoint;
        try (var cluster = new RaftTestCluster(directory, 3)) {
            endpoint = cluster.configs.get(NODE_1).voters().get(NODE_2);
            cluster.start(NODE_1);
            assertOffline(endpoint);
            cluster.start(NODE_2);
            cluster.stop(NODE_2);
            assertOffline(endpoint);
            cluster.start(NODE_2);
            assertNotNull(cluster.leader());
        }
        try (var listener = new ServerSocket()) {
            listener.setReuseAddress(true);
            listener.bind(endpoint);
        }
    }

    private static void assertOffline(InetSocketAddress endpoint) throws IOException {
        // A listening placeholder would accept votes. A free port could deliver them to an unrelated TLS server.
        try (var client = new Socket(); var listener = new ServerSocket()) {
            assertThrows(ConnectException.class, () -> client.connect(endpoint, 2000));
            listener.setReuseAddress(false);
            assertThrows(BindException.class, () -> listener.bind(endpoint));
        }
    }

    @Test
    void peerStatusTracksElectionFailuresWithoutALeader() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            cluster.startAll();
            String leader = cluster.leader();
            var voter = cluster.nodes.get(leader);
            var peers = voter.peerStatus().keySet();
            assertEquals(2, peers.size());
            assertFalse(peers.contains(leader));
            await(() -> voter.peerStatus().values().stream().allMatch(p -> Boolean.TRUE.equals(p.reachable())) ? true : null);
            for (String id : peers) {
                cluster.stop(id);
            }
            await(() -> voter.leadership().leaderId().isEmpty() && voter.peerStatus().values().stream().allMatch(p -> Boolean.FALSE.equals(p.reachable())) ? true : null);
            voter.peerStatus().forEach((id, status) -> {
                assertEquals(cluster.configs.get(leader).voters().get(id), status.address());
                assertTrue(status.lastContact() > 0);
                assertTrue(status.lastFailure() >= status.lastContact());
            });
        }
    }

    @Test
    void failedBindReleasesStorageAndAllowsTheSameNodeToStart() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 1)) {
            InetSocketAddress address = cluster.takeEndpoint(NODE_1);
            try (ServerSocket occupied = new ServerSocket()) {
                occupied.bind(address);
                assertThrows(IOException.class, () -> cluster.start(NODE_1));
            }
            cluster.start(NODE_1);
            assertEquals(NODE_1, cluster.leader());
            long committed = cluster.submit(NODE_1, bytes("started after bind failure"));
            cluster.awaitApplied(committed, NODE_1);
        }
    }

    @Test
    void failedStartupRecoveryReleasesResourcesAndKeepsCommittedData() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 1)) {
            cluster.start(NODE_1);
            assertEquals(NODE_1, cluster.leader());
            long index = cluster.submit(NODE_1, bytes("recover me"));
            cluster.stop(NODE_1);

            cluster.takeEndpoint(NODE_1);
            RaftConfig config = cluster.configs.get(NODE_1);
            var failure = new AssertionError("recovery listener failed");
            assertSame(failure, assertThrows(AssertionError.class, () -> {
                try (var ignored = config.commandHandler(new RaftTestMachine()).onApplied(applied -> {
                    throw failure;
                }).build()) {
                    fail("Expected startup recovery to fail");
                }
            }));

            RaftTestMachine recovered = new RaftTestMachine();
            var recoveryThread = new AtomicReference<Thread>();
            try (var node = config.commandHandler(recovered).onLeadership(recovered::onLeadership).onApplied(event -> {
                recovered.afterApplied(event);
                recoveryThread.compareAndSet(null, Thread.currentThread());
            }).build()) {
                assertNotNull(recoveryThread.get());
                assertNotSame(Thread.currentThread(), recoveryThread.get());
                assertEquals(List.of(index), recovered.eventIndices());
                assertArrayEquals(bytes("recover me"), recovered.command(index));
                await(() -> node.leadership().role() == RaftRole.LEADER ? true : null);
                assertTrue(node.submit(bytes("after recovery")).get(5, TimeUnit.SECONDS) > index);
            }
        }
    }

    @Test
    void majorityTakesOverAndReplacesDurableMinoritySuffix() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 3)) {
            cluster.startAll();
            String oldLeader = cluster.leader();
            long oldTerm = cluster.nodes.get(oldLeader).leadership().term();
            long base = cluster.submit(oldLeader, bytes("base"));
            cluster.awaitApplied(base, NODE_1, NODE_2, NODE_3);
            for (RaftNode member : cluster.nodes.values()) {
                assertEquals(Optional.of(oldLeader), member.leadership().leaderId());
            }
            RaftConfig elected = cluster.configs.get(oldLeader);
            assertEquals(oldLeader, elected.nodeId());
            InetSocketAddress endpoint = elected.voters().get(oldLeader);
            assertNotEquals(oldLeader, endpoint.getHostString() + ":" + endpoint.getPort());
            String[] followers = cluster.configs.keySet().stream().filter(id -> !id.equals(oldLeader)).toArray(String[]::new);
            for (String follower : followers) {
                cluster.stop(follower);
            }
            Future<Long> abandoned = cluster.nodes.get(oldLeader).submit(bytes("minority"));
            assertThrows(ExecutionException.class, () -> abandoned.get(8, TimeUnit.SECONDS));
            assertEquals(List.of(base), cluster.machines.get(oldLeader).indices());
            assertEquals(List.of(base), cluster.machines.get(oldLeader).eventIndices());
            cluster.stop(oldLeader);
            try (RaftStore store = openStore(cluster.configs.get(oldLeader))) {
                assertEquals(base, store.commit());
                assertEquals(base + 1, store.log().lastIndex());
                assertArrayEquals(bytes("minority"), store.log().entry(base + 1).command());
                assertEquals(oldTerm, store.log().termAt(base + 1));
            }

            for (String follower : followers) {
                cluster.start(follower);
            }
            String newLeader = cluster.leader();
            assertNotEquals(oldLeader, newLeader);
            assertTrue(cluster.nodes.get(newLeader).leadership().term() > oldTerm);
            long good = cluster.submit(newLeader, bytes("replacement"));
            cluster.awaitApplied(good, followers);
            cluster.start(oldLeader);
            cluster.awaitApplied(good, oldLeader);
            assertEquals(List.of(base, good), cluster.machines.get(oldLeader).indices());
            assertArrayEquals(bytes("replacement"), cluster.machines.get(oldLeader).command(good));
            cluster.stop(oldLeader);
            try (RaftStore store = openStore(cluster.configs.get(oldLeader))) {
                assertEquals(good, store.commit());
                assertTrue(store.log().termAt(base + 1) > oldTerm);
                assertNull(store.log().entry(base + 1).command());
            }
        }
    }

    @Test
    void checksExpectedTermOnTheRaftLoopAndRejectsItAfterTheSameNodeIsReelected() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 3)) {
            var pauseAfterDemotion = new AtomicBoolean();
            var demoted = new CountDownLatch(1);
            var resume = new CountDownLatch(1);
            RaftTestMachine machine = new RaftTestMachine();
            RaftConfig config = cluster.configs.get(NODE_1).electionTimeoutMillis(650, 800);
            cluster.configs.get(NODE_2).electionTimeoutMillis(1200, 1450);
            cluster.configs.get(NODE_3).electionTimeoutMillis(2200, 2500);
            config.commandHandler(machine).onApplied(machine::afterApplied).onLeadership(state -> {
                machine.onLeadership(state);
                if (state.role() == RaftRole.FOLLOWER && pauseAfterDemotion.compareAndSet(true, false)) {
                    demoted.countDown();
                    try {
                        assertTrue(resume.await(15, TimeUnit.SECONDS));
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(failure);
                    }
                }
            });
            RaftNode local = cluster.startConfigured(NODE_1);
            cluster.machines.put(NODE_1, machine);
            cluster.start(NODE_2);
            cluster.start(NODE_3);
            assertEquals(NODE_1, cluster.leader());
            long originalTerm = local.leadership().term();
            long initialIndex = local.submit(bytes("original leader"), originalTerm).get(5, TimeUnit.SECONDS);
            cluster.awaitApplied(initialIndex, NODE_1, NODE_2, NODE_3);

            String interimLeader;
            Future<Long> queued;
            try {
                pauseAfterDemotion.set(true);
                cluster.stop(NODE_2);
                cluster.stop(NODE_3);
                assertTrue(demoted.await(6, TimeUnit.SECONDS));
                queued = local.submit(bytes("queued while demoted"), originalTerm);
                assertFalse(queued.isDone(), "the submission must wait for the Raft event loop");

                cluster.start(NODE_2);
                cluster.start(NODE_3);
                interimLeader = cluster.leader();
                assertNotEquals(NODE_1, interimLeader);
            } finally {
                resume.countDown();
            }
            assertThrows(ExecutionException.class, () -> queued.get(5, TimeUnit.SECONDS));
            await(() -> local.leadership().leaderId().filter(interimLeader::equals).orElse(null));
            long interimIndex = cluster.submit(interimLeader, bytes("different leader"));
            cluster.awaitApplied(interimIndex, NODE_1, NODE_2, NODE_3);

            cluster.stop(interimLeader);
            assertEquals(NODE_1, cluster.leader());
            long currentTerm = local.leadership().term();
            assertTrue(currentTerm > originalTerm);
            long baseline = local.submit(bytes("current leader"), currentTerm).get(5, TimeUnit.SECONDS);
            var stale = local.submit(bytes("stale work"), originalTerm);
            var failure = assertThrows(ExecutionException.class, () -> stale.get(5, TimeUnit.SECONDS));
            var rejection = assertInstanceOf(RaftNotLeaderException.class, failure.getCause());
            assertEquals(OptionalLong.of(originalTerm), rejection.expectedTerm());
            assertEquals(currentTerm, rejection.leadership().term());
            assertEquals(RaftRole.LEADER, rejection.leadership().role());
            var invalid = local.submit(bytes("invalid term"), 0);
            assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, invalid::get).getCause());

            long fresh = local.submit(bytes("fresh work"), currentTerm).get(5, TimeUnit.SECONDS);
            assertEquals(baseline + 1, fresh, "rejected commands must not consume a log index");
            cluster.stop(NODE_1);
            try (RaftStore store = openStore(config)) {
                assertEquals(fresh, store.commit());
                assertEquals(fresh, store.log().lastIndex());
                assertArrayEquals(bytes("fresh work"), store.log().entry(baseline + 1).command());
            }
        }
    }

    @Test
    void catchesUpThroughMultiChunkSnapshotAndReplaysRetainedSuffixOnRestart() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 3)) {
            cluster.startAll();
            String leader = cluster.leader();
            List<String> followers = cluster.configs.keySet().stream().filter(id -> !id.equals(leader)).toList();
            String lagging = followers.get(0);
            String healthyFollower = followers.get(1);
            long initial = cluster.submit(leader, bytes("initial"));
            cluster.awaitApplied(initial, NODE_1, NODE_2, NODE_3);
            cluster.stop(lagging);

            byte[] large = new byte[RaftConstants.SNAPSHOT_CHUNK * 2 + 11];
            new java.util.Random(12).nextBytes(large);
            long compacted = cluster.submit(leader, large);
            assertEquals(compacted, cluster.nodes.get(leader).takeSnapshot().get(8, TimeUnit.SECONDS));
            long tail = cluster.submit(leader, bytes("tail"));
            cluster.awaitApplied(tail, healthyFollower);

            cluster.start(lagging);
            cluster.awaitApplied(tail, lagging);
            RaftTestMachine caughtUp = cluster.machines.get(lagging);
            assertEquals(1, caughtUp.restores());
            assertEquals(List.of(initial, compacted, tail), caughtUp.indices());
            assertEquals(List.of(initial, compacted, tail), caughtUp.eventIndices());
            assertEquals(List.of(RaftAppliedKind.COMMAND, RaftAppliedKind.SNAPSHOT, RaftAppliedKind.COMMAND), caughtUp.eventKinds());
            assertArrayEquals(large, caughtUp.command(compacted));
            assertArrayEquals(bytes("tail"), caughtUp.command(tail));

            // Start recovered nodes while every peer is offline. Recovery must not depend on an election.
            for (String id : List.copyOf(cluster.nodes.keySet())) {
                cluster.stop(id);
            }
            for (String id : List.of(leader, lagging)) {
                try (RaftStore store = openStore(cluster.configs.get(id))) {
                    assertEquals(compacted, store.log().snapshot().index());
                    assertEquals(tail, store.commit());
                }
                cluster.start(id);
                assertEquals(1, cluster.machines.get(id).restores());
                assertEquals(List.of(initial, compacted, tail), cluster.machines.get(id).indices());
                assertEquals(List.of(compacted, tail), cluster.machines.get(id).eventIndices());
                assertEquals(List.of(RaftAppliedKind.SNAPSHOT, RaftAppliedKind.COMMAND), cluster.machines.get(id).eventKinds());
                assertArrayEquals(large, cluster.machines.get(id).command(compacted));
                cluster.stop(id);
            }
        }
    }

    @Test
    void oneVoterRecoversWithTheSameIdAtANewTcpPort() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 1)) {
            cluster.startAll();
            assertEquals(NODE_1, cluster.leader());
            long index = cluster.submit(NODE_1, new byte[0]);
            assertEquals(List.of(index), cluster.machines.get(NODE_1).indices());
            assertEquals(index, cluster.nodes.get(NODE_1).takeSnapshot().get(8, TimeUnit.SECONDS));
            RaftConfig config = cluster.configs.get(NODE_1);
            InetSocketAddress previousEndpoint = config.voters().get(NODE_1);
            InetSocketAddress nextEndpoint;
            try (var reservation = new ServerSocket()) {
                reservation.bind(new InetSocketAddress("127.0.0.1", 0));
                nextEndpoint = (InetSocketAddress) reservation.getLocalSocketAddress();
                assertNotEquals(previousEndpoint, nextEndpoint);
                cluster.stop(NODE_1);
            }

            config.localAddress(nextEndpoint);
            cluster.start(NODE_1);
            try (var socket = new Socket(nextEndpoint.getAddress(), nextEndpoint.getPort())) {
                assertTrue(socket.isConnected());
            }
            assertEquals(List.of(index), cluster.machines.get(NODE_1).indices());
            assertEquals(1, cluster.machines.get(NODE_1).restores());
            assertEquals(NODE_1, cluster.leader());
            byte[] largest = new byte[RaftNode.MAX_COMMAND_BYTES];
            assertTrue(cluster.submit(NODE_1, largest) > index);
            assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, () -> cluster.nodes.get(NODE_1).submit(new byte[largest.length + 1]).get()).getCause());
        }
    }

    @Test
    void appliesTheCurrentProposalAndFailsQueuedRequestsWhenTheNodeStops() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 1)) {
            RaftTestMachine machine = new RaftTestMachine();
            var runningNode = new AtomicReference<RaftNode>();
            var applying = new CountDownLatch(1);
            var finishApplication = new CountDownLatch(1);
            cluster.takeEndpoint(NODE_1);
            try (RaftNode node = cluster.configs.get(NODE_1).commandHandler(machine).onLeadership(machine::onLeadership).onApplied(event -> {
                machine.afterApplied(event);
                applying.countDown();
                try {
                    assertTrue(finishApplication.await(5, TimeUnit.SECONDS));
                    runningNode.get().close();
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(failure);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }).build()) {
                runningNode.set(node);
                try {
                    await(() -> node.leadership().role() == RaftRole.LEADER ? true : null);
                    var proposal = node.submit(bytes("applied before close"));
                    assertTrue(applying.await(5, TimeUnit.SECONDS));
                    assertFalse(proposal.isDone());
                    var snapshot = node.takeSnapshot();
                    assertFalse(snapshot.isDone());

                    finishApplication.countDown();
                    long index = proposal.get(5, TimeUnit.SECONDS);
                    assertEquals(List.of(index), machine.eventIndices());
                    Throwable failure = assertThrows(ExecutionException.class, () -> snapshot.get(5, TimeUnit.SECONDS)).getCause();
                    assertEquals("Raft node is closed", failure.getMessage());
                    var rejected = node.submit(bytes("after stopping"));
                    assertSame(failure, assertThrows(ExecutionException.class, rejected::get).getCause());
                } finally {
                    finishApplication.countDown();
                }
            }
        }
    }

    @Test
    void rejectsOversizeSnapshotAndKeepsTheNodeUsable() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 1)) {
            cluster.startAll();
            assertEquals(NODE_1, cluster.leader());
            long first = cluster.submit(NODE_1, bytes("first"));
            RaftNode node = cluster.nodes.get(NODE_1);
            RaftTestMachine machine = cluster.machines.get(NODE_1);
            machine.makeSnapshotOversize(true);
            ExecutionException rejection = assertThrows(ExecutionException.class, () -> node.takeSnapshot().get(8, TimeUnit.SECONDS));
            assertInstanceOf(IllegalArgumentException.class, rejection.getCause());
            assertEquals(RaftRole.LEADER, node.leadership().role());

            machine.makeSnapshotOversize(false);
            long second = cluster.submit(NODE_1, bytes("second"));
            assertTrue(second > first);
            assertEquals(second, node.takeSnapshot().get(8, TimeUnit.SECONDS));
        }
    }

    @Test
    void leadershipAndApplicationListenersObserveSeparateOrderedEvents() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 1)) {
            cluster.start(NODE_1);
            assertEquals(NODE_1, cluster.leader());
            RaftTestMachine machine = cluster.machines.get(NODE_1);
            await(() -> machine.roles().contains(RaftRole.LEADER) ? true : null);
            RaftNode node = cluster.nodes.get(NODE_1);
            long currentTerm = node.leadership().term();
            assertEquals(List.of(RaftRole.CANDIDATE, RaftRole.LEADER), machine.roles());
            assertEquals(List.of(currentTerm, currentTerm), machine.leadershipTerms());
            long one = cluster.submit(NODE_1, bytes("first"));
            long two = cluster.submit(NODE_1, new byte[0]);
            assertEquals(List.of(one, two), machine.eventIndices());
            assertEquals(List.of(RaftAppliedKind.COMMAND, RaftAppliedKind.COMMAND), machine.eventKinds());
            assertEquals(currentTerm, machine.event(one).term());
            byte[] copy = machine.event(one).command();
            copy[0] = 0;
            assertArrayEquals(bytes("first"), machine.event(one).command());
            assertArrayEquals(new byte[0], machine.event(two).command());
            assertEquals(two, node.takeSnapshot().get(8, TimeUnit.SECONDS));
            assertEquals(List.of(one, two), machine.eventIndices());
            cluster.stop(NODE_1);
            assertEquals(List.of(RaftRole.CANDIDATE, RaftRole.LEADER, RaftRole.STOPPED), machine.roles());
        }
    }

    @Test
    void evenVoterCountRequiresStrictMajority() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 2)) {
            cluster.start(NODE_1);
            await(() -> cluster.nodes.get(NODE_1).leadership().term() > 0 ? true : null);
            assertTrue(cluster.nodes.get(NODE_1).leadership().leaderId().isEmpty());
            assertInstanceOf(RaftNotLeaderException.class, assertThrows(ExecutionException.class, () -> cluster.nodes.get(NODE_1).submit(bytes("without majority")).get()).getCause());
            cluster.start(NODE_2);
            String leader = cluster.leader();
            long index = cluster.submit(leader, bytes("with majority"));
            byte[] command = new byte[RaftNode.MAX_COMMAND_BYTES];
            List<Future<Long>> submitted = new ArrayList<>();
            for (int i = 1; i <= 6; i++) {
                command[0] = (byte) i;
                submitted.add(cluster.nodes.get(leader).submit(command));
            }
            for (int i = 0; i < submitted.size(); i++) {
                long expected = index + i + 1;
                assertEquals(expected, submitted.get(i).get(8, TimeUnit.SECONDS));
                cluster.awaitApplied(expected, NODE_1, NODE_2);
                for (String id : List.of(NODE_1, NODE_2)) {
                    byte[] applied = cluster.machines.get(id).command(expected);
                    assertEquals(command.length, applied.length);
                    assertEquals(i + 1, applied[0]);
                }
            }
        }
    }

    @Test
    void fiveVotersKeepProgressAfterLeaderAndOneFollowerDisconnect() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 5)) {
            cluster.startAll();
            String oldLeader = cluster.leader();
            long first = cluster.submit(oldLeader, bytes("before failover"));
            cluster.awaitApplied(first, NODE_1, NODE_2, NODE_3, NODE_4, NODE_5);
            cluster.stop(cluster.configs.keySet().stream().filter(id -> !id.equals(oldLeader)).findFirst().orElseThrow());
            cluster.stop(oldLeader);
            String newLeader = cluster.leader();
            assertNotEquals(oldLeader, newLeader);
            long second = cluster.submit(newLeader, bytes("after failover"));
            String[] survivors = cluster.nodes.keySet().stream().toArray(String[]::new);
            cluster.awaitApplied(second, survivors);
            for (String survivor : survivors) {
                assertEquals(List.of(first, second), cluster.machines.get(survivor).indices());
            }
        }
    }

    @Test
    void ignoresUnmatchedRepliesAndReconnectsAfterRpcDeadline() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 3); ServerSocket peer = new ServerSocket()) {
            RaftConfig config = cluster.configs.get(NODE_1);
            peer.bind(cluster.takeEndpoint(NODE_2));
            peer.setSoTimeout(5000);
            cluster.start(NODE_1);
            RaftNode node = cluster.nodes.get(NODE_1);
            long term;
            try (Socket first = peer.accept()) {
                first.setSoTimeout(3000);
                RaftMessage vote = readMessage(first);
                assertInstanceOf(RaftRequest4Vote.class, vote.request());
                term = vote.term();
                sendReply(first, config.clusterId(), vote.id() + 5, term + 100, new RaftReply(RaftRpcKind.VOTE, true, 0, 0));
                sendReply(first, config.clusterId(), vote.id(), term, new RaftReply(RaftRpcKind.VOTE, true, 0, 0));
                RaftMessage append = readMessage(first);
                assertEquals(term, append.term());
                RaftRequest4Append request = assertInstanceOf(RaftRequest4Append.class, append.request());
                sendReply(first, config.clusterId(), append.id(), term + 100, new RaftReply(RaftRpcKind.VOTE, true, 0, 0));
                sendReply(first, config.clusterId(), append.id() + 5, term + 100, new RaftReply(RaftRpcKind.APPEND, true, request.lastIndex(), 0));
                assertEquals(-1, first.getInputStream().read(), "the unmatched responses must leave the RPC to expire");
            }
            Future<Long> submitted = node.submit(bytes("after timeout"));
            try (Socket second = peer.accept()) {
                second.setSoTimeout(3000);
                while (!submitted.isDone()) {
                    RaftMessage append = readMessage(second);
                    assertEquals(term, append.term());
                    RaftRequest4Append request = assertInstanceOf(RaftRequest4Append.class, append.request());
                    sendReply(second, config.clusterId(), append.id(), term, new RaftReply(RaftRpcKind.APPEND, true, request.lastIndex(), 0));
                    if (request.entries.stream().anyMatch(entry -> entry.command() != null)) {
                        break;
                    }
                }
                long committed = submitted.get(2, TimeUnit.SECONDS);
                assertEquals(List.of(committed), cluster.machines.get(NODE_1).indices());
            }
        }
    }

    @Test
    void matchingVoteReplyFromAnOlderTermDoesNotElectTheCandidate() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 3); ServerSocket peer = new ServerSocket()) {
            RaftConfig config = cluster.configs.get(NODE_1);
            try (RaftStore store = openStore(config)) {
                store.saveTerm(1, null);
            }
            peer.bind(cluster.takeEndpoint(NODE_2));
            peer.setSoTimeout(5000);
            cluster.start(NODE_1);
            try (Socket connection = peer.accept()) {
                connection.setSoTimeout(3000);
                RaftMessage vote = readMessage(connection);
                assertInstanceOf(RaftRequest4Vote.class, vote.request());
                var granted = new RaftReply(RaftRpcKind.VOTE, true, 0, 0);
                sendReply(connection, config.clusterId(), vote.id(), vote.term() - 1, granted);

                RaftMessage retry = readMessage(connection);
                assertInstanceOf(RaftRequest4Vote.class, retry.request());
                assertEquals(vote.term(), retry.term());
                assertEquals(RaftRole.CANDIDATE, cluster.nodes.get(NODE_1).leadership().role());
                sendReply(connection, config.clusterId(), retry.id(), retry.term(), granted);
                assertInstanceOf(RaftRequest4Append.class, readMessage(connection).request());
                assertEquals(NODE_1, cluster.leader());
            }
        }
    }

    @Test
    void inheritedEntriesCommitOnlyAfterAQuorumReplicatesACurrentTermEntry() throws Exception {
        int inheritedCount = RaftConstants.MAX_ENTRIES;
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 3); ServerSocket peer = new ServerSocket()) {
            RaftConfig config = cluster.configs.get(NODE_1);
            try (RaftStore store = openStore(config)) {
                store.saveTerm(1, null);
                var inherited = new RaftLogEntryRecord(1, bytes("inherited"));
                store.splice(1, Collections.nCopies(inheritedCount, inherited), 0);
            }
            peer.bind(cluster.takeEndpoint(NODE_2));
            peer.setSoTimeout(5000);
            cluster.start(NODE_1);
            try (Socket connection = peer.accept()) {
                connection.setSoTimeout(3000);
                RaftMessage vote = readMessage(connection);
                assertInstanceOf(RaftRequest4Vote.class, vote.request());
                sendReply(connection, config.clusterId(), vote.id(), vote.term(), new RaftReply(RaftRpcKind.VOTE, true, 0, 0));

                RaftMessage first = readMessage(connection);
                var firstBatch = assertInstanceOf(RaftRequest4Append.class, first.request());
                assertEquals(inheritedCount, firstBatch.prevIndex);
                sendReply(connection, config.clusterId(), first.id(), first.term(), new RaftReply(RaftRpcKind.APPEND, false, 1, 0));

                RaftMessage replay = readMessage(connection);
                var oldBatch = assertInstanceOf(RaftRequest4Append.class, replay.request());
                assertEquals(0, oldBatch.prevIndex);
                assertEquals(inheritedCount, oldBatch.lastIndex());
                sendReply(connection, config.clusterId(), replay.id(), replay.term(), new RaftReply(RaftRpcKind.APPEND, true, inheritedCount, 0));

                RaftMessage current = readMessage(connection);
                var currentBatch = assertInstanceOf(RaftRequest4Append.class, current.request());
                assertEquals(inheritedCount, currentBatch.prevIndex);
                assertEquals(inheritedCount + 1, currentBatch.lastIndex());
                assertEquals(current.term(), currentBatch.entries.get(0).term());
                assertEquals(0, currentBatch.commitIndex);
                assertTrue(cluster.machines.get(NODE_1).indices().isEmpty());
                var accepted = new RaftReply(RaftRpcKind.APPEND, true, currentBatch.lastIndex(), 0);
                sendReply(connection, config.clusterId(), current.id(), current.term(), accepted);
                cluster.awaitApplied(inheritedCount, NODE_1);
                cluster.stop(NODE_1);
                try (RaftStore store = openStore(config)) {
                    assertEquals(currentBatch.lastIndex(), store.commit());
                }
            }
        }
    }

    private static RaftMessage readMessage(Socket socket) throws IOException {
        DataInputStream in = new DataInputStream(socket.getInputStream());
        int length = in.readInt();
        assertTrue(length > 0 && length <= RaftConstants.MAX_FRAME);
        return RaftProtocolCodec.decode(in.readNBytes(length));
    }

    private static void sendReply(Socket socket, String cluster, long correlation, long term, RaftReply reply) throws IOException {
        socket.getOutputStream().write(RaftProtocolCodec.encode(new RaftMessage(cluster, NODE_2, correlation, term, null, reply)));
    }

    @Test
    void replicatesLogicalVoterIdsOverIpv6TcpEndpoints() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, List.of(NODE_1, NODE_2), "::1")) {
            cluster.startAll();
            String leader = cluster.leader();
            assertTrue(List.of(NODE_1, NODE_2).contains(leader));
            long index = cluster.submit(leader, bytes("IPv6 transport"));
            cluster.awaitApplied(index, NODE_1, NODE_2);
            for (RaftNode node : cluster.nodes.values()) {
                assertEquals(Optional.of(leader), node.leadership().leaderId());
            }
            for (String member : List.copyOf(cluster.nodes.keySet())) {
                cluster.stop(member);
                try (RaftStore store = openStore(cluster.configs.get(member))) {
                    assertEquals(leader, store.votedFor());
                    assertEquals(index, store.commit());
                }
            }
        }
    }

    @Test
    void ipv4AddressVoterIdsReplicateOverSeparateTcpPortsAndRecover() throws Exception {
        verifyAddressVoters(List.of("10.0.0.12:9201", "10.0.0.12:9202"), "127.0.0.1");
    }

    @Test
    void ipv6AddressVoterIdsReplicateOverSeparateTcpPortsAndRecover() throws Exception {
        verifyAddressVoters(List.of("[2001:db8::12]:9201", "[2001:db8::12]:9202"), "::1");
    }

    private void verifyAddressVoters(List<String> ids, String host) throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, ids, host)) {
            for (String member : ids) {
                RaftConfig config = cluster.configs.get(member);
                int announcedPort = Integer.parseInt(member.substring(member.lastIndexOf(':') + 1));
                assertEquals(member, config.nodeId());
                assertNotEquals(announcedPort, config.voters().get(member).getPort());
            }
            cluster.startAll();
            String leader = cluster.leader();
            long term = cluster.nodes.get(leader).leadership().term();
            byte[] command = bytes("address voter");
            long index = cluster.submit(leader, command);
            cluster.awaitApplied(index, ids.toArray(String[]::new));
            for (String member : ids) {
                assertEquals(Optional.of(leader), cluster.nodes.get(member).leadership().leaderId());
                cluster.stop(member);
            }
            for (String member : ids) {
                try (RaftStore store = openStore(cluster.configs.get(member))) {
                    assertEquals(term, store.term());
                    assertEquals(leader, store.votedFor());
                    assertEquals(index, store.commit());
                }
            }
            cluster.startAll();
            for (String member : ids) {
                assertArrayEquals(command, cluster.machines.get(member).command(index));
            }
        }
    }

    @Test
    void snapshotChunkResumeAndStaleTermAreHandledOverTcp() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 3)) {
            cluster.start(NODE_1);
            String id = cluster.configs.get(NODE_1).clusterId();
            InetSocketAddress address = cluster.configs.get(NODE_1).voters().get(NODE_1);
            long term = 200;
            byte[] payload = RaftTestMachine.encode(Map.of(5L, new byte[RaftConstants.SNAPSHOT_CHUNK + 41]));
            byte[] first = Arrays.copyOfRange(payload, 0, RaftConstants.SNAPSHOT_CHUNK);
            byte[] last = Arrays.copyOfRange(payload, first.length, payload.length);
            RaftRequest4Snapshot prefix = new RaftRequest4Snapshot(5, term, payload.length, 0, first);
            RaftRequest4Snapshot suffix = new RaftRequest4Snapshot(5, term, payload.length, first.length, last);
            try (RaftTestRpcClient client = new RaftTestRpcClient(id, address)) {
                assertEquals(first.length, client.request(term, prefix).reply().position());
                assertEquals(0, cluster.machines.get(NODE_1).restores());
            }
            try (RaftTestRpcClient client = new RaftTestRpcClient(id, address)) {
                RaftMessage repeated = client.request(term, prefix);
                assertFalse(repeated.reply().accepted());
                assertEquals(first.length, repeated.reply().position());
            }
            cluster.stop(NODE_1);
            cluster.start(NODE_1);
            try (RaftTestRpcClient client = new RaftTestRpcClient(id, address)) {
                assertEquals(0, client.request(term, suffix).reply().position());
                assertTrue(client.request(term, prefix).reply().accepted());
                RaftMessage staged = client.request(term, suffix);
                assertFalse(staged.reply().accepted());
                assertEquals(first.length, staged.reply().position());
                await(() -> cluster.machines.get(NODE_1).restores() == 1 ? true : null);
                assertEquals(1, cluster.machines.get(NODE_1).restores());
                assertEquals(payload.length, client.request(term, suffix).reply().position());
                assertEquals(1, cluster.machines.get(NODE_1).restores());
                assertEquals(List.of(5L), cluster.machines.get(NODE_1).eventIndices());
                assertEquals(List.of(RaftAppliedKind.SNAPSHOT), cluster.machines.get(NODE_1).eventKinds());
                RaftMessage stale = client.request(term - 1, new RaftRequest4Append(5, term - 1, 5, List.of()));
                assertFalse(stale.reply().accepted());
                assertEquals(term, stale.term());
            }
        }
    }

    @Test
    void rejectsOversizedFrameAndKeepsListenerAvailable() throws Exception {
        try (RaftTestCluster cluster = new RaftTestCluster(directory, 3)) {
            cluster.start(NODE_1);
            RaftConfig config = cluster.configs.get(NODE_1);
            InetSocketAddress address = config.voters().get(NODE_1);
            try (Socket socket = new Socket()) {
                socket.connect(address, 2000);
                socket.setSoTimeout(3000);
                new DataOutputStream(socket.getOutputStream()).writeInt(RaftConstants.MAX_FRAME + 1);
                assertEquals(-1, socket.getInputStream().read());
            }
            try (RaftTestRpcClient foreign = new RaftTestRpcClient(config.clusterId() + "-other", address)) {
                assertThrows(EOFException.class, () -> foreign.request(201, new RaftRequest4Vote(0, 0)));
            }
            try (RaftTestRpcClient unknown = new RaftTestRpcClient(config.clusterId(), address, "node-unknown")) {
                assertThrows(EOFException.class, () -> unknown.request(201, new RaftRequest4Vote(0, 0)));
            }
            try (RaftTestRpcClient client = new RaftTestRpcClient(config.clusterId(), address)) {
                assertTrue(client.request(200, new RaftRequest4Vote(0, 0)).reply().accepted());
                assertTrue(client.request(200, new RaftRequest4Vote(0, 0)).reply().accepted());
            }
            cluster.stop(NODE_1);
            cluster.start(NODE_1);
            try (RaftTestRpcClient client = new RaftTestRpcClient(config.clusterId(), address, NODE_3)) {
                assertFalse(client.request(200, new RaftRequest4Vote(0, 0)).reply().accepted());
                assertTrue(client.request(201, new RaftRequest4Vote(0, 0)).reply().accepted());
            }
        }
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    static <T> T await(Supplier<T> condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        do {
            T value = condition.get();
            if (value != null) {
                return value;
            }
            Thread.sleep(15);
        } while (System.nanoTime() - deadline < 0);
        return fail("Timed out waiting for Raft progress");
    }

}
