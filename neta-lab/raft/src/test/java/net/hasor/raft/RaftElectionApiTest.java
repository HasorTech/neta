/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.raft.model.RaftRole;
import net.hasor.raft.transport.model.RaftRequest4Append;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static net.hasor.raft.RaftTcpTest.await;
import static net.hasor.raft.RaftTestCluster.NODE_1;
import static net.hasor.raft.RaftTestCluster.NODE_2;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class RaftElectionApiTest {
    @TempDir
    Path directory;

    @Test
    void requestElectionObservesANewerLeaderWithoutStoppingVoters() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            cluster.startAll();
            String initialId = cluster.leader();
            RaftNode initial = cluster.nodes.get(initialId);
            long initialTerm = initial.leadership().term();
            String[] voters = cluster.nodes.keySet().toArray(String[]::new);
            long first = cluster.submit(initialId, new byte[] { 1 });
            cluster.awaitApplied(first, voters);

            String follower = cluster.nodes.keySet().stream().filter(id -> !id.equals(initialId)).findFirst().orElseThrow();
            var rejected = cluster.nodes.get(follower).requestElection();
            var notLeader = assertInstanceOf(RaftNotLeaderException.class, assertThrows(ExecutionException.class, () -> rejected.get(5, TimeUnit.SECONDS)).getCause());
            assertEquals(initialId, notLeader.leadership().leaderId().orElseThrow());

            var elected = initial.requestElection().get(8, TimeUnit.SECONDS);
            assertTrue(elected.term() > initialTerm);
            String leader = elected.leaderId().orElseThrow();
            assertEquals(leader, cluster.leader());
            assertTrue(cluster.machines.get(initialId).roles().contains(RaftRole.FOLLOWER));

            long next = cluster.submit(leader, new byte[] { 2 });
            cluster.awaitApplied(next, voters);
        }
    }

    @Test
    void campaignElectsTheCallingFollowerWithoutStoppingTheOldLeader() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            cluster.startAll();
            String initialId = cluster.leader();
            long initialTerm = cluster.nodes.get(initialId).leadership().term();
            String[] voters = cluster.nodes.keySet().toArray(String[]::new);
            long first = cluster.submit(initialId, new byte[] { 1 });
            cluster.awaitApplied(first, voters);

            String candidate = cluster.nodes.keySet().stream().filter(id -> !id.equals(initialId)).findFirst().orElseThrow();
            var elected = cluster.nodes.get(candidate).requestLeader(0).get(5, TimeUnit.SECONDS);
            assertEquals(RaftRole.LEADER, elected.role());
            assertEquals(candidate, elected.leaderId().orElseThrow());
            assertTrue(elected.term() > initialTerm);

            long next = cluster.submit(candidate, new byte[] { 2 });
            cluster.awaitApplied(next, voters);
            assertEquals(RaftRole.FOLLOWER, cluster.nodes.get(initialId).leadership().role());
        }
    }

    @Test
    void aSingleVoterCanWinBothAnOpenElectionAndItsOwnCampaign() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 1)) {
            cluster.start(NODE_1);
            assertEquals(NODE_1, cluster.leader());
            RaftNode node = cluster.nodes.get(NODE_1);
            long initialTerm = node.leadership().term();
            var elected = node.requestElection().get(8, TimeUnit.SECONDS);
            assertEquals(NODE_1, elected.leaderId().orElseThrow());
            assertTrue(elected.term() > initialTerm);

            var campaigning = node.requestLeader(0).get(5, TimeUnit.SECONDS);
            assertEquals(NODE_1, campaigning.leaderId().orElseThrow());
            assertEquals(elected.term() + 1, campaigning.term());
        }
    }

    @Test
    void aCampaignTimesOutWithoutAMajorityAndASecondOneFailsOnClose() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            cluster.start(NODE_1);
            RaftNode candidate = cluster.nodes.get(NODE_1);
            var attempt = candidate.requestLeader();
            assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS)).getCause());

            var next = candidate.requestLeader(0);
            candidate.takeSnapshot().get(5, TimeUnit.SECONDS);
            assertFalse(next.isDone());
            cluster.stop(NODE_1);
            var closed = assertThrows(ExecutionException.class, () -> next.get(5, TimeUnit.SECONDS)).getCause();
            assertEquals("Raft node is closed", closed.getMessage());
        }
    }

    @Test
    void aCampaignFailsWhenItObservesAnotherLeader() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            cluster.start(NODE_1);
            RaftNode candidate = cluster.nodes.get(NODE_1);
            var attempt = candidate.requestLeader(0);
            var campaigning = await(() -> candidate.leadership().role() == RaftRole.CANDIDATE ? candidate.leadership() : null);

            RaftConfig config = cluster.configs.get(NODE_1);
            try (var peer = new RaftTestRpcClient(config.clusterId(), config.voters().get(NODE_1), NODE_2)) {
                assertTrue(peer.request(campaigning.term() + 1, new RaftRequest4Append(0, 0, 0, List.of())).reply().accepted());
            }
            var defeated = assertInstanceOf(RaftNotLeaderException.class, assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS)).getCause());
            assertEquals(NODE_2, defeated.leadership().leaderId().orElseThrow());
            assertEquals(RaftRole.FOLLOWER, candidate.leadership().role());
        }
    }

    @Test
    void requestLeaderRetriesOnceAfterTheFirstRoundTimesOut() throws Exception {
        try (var cluster = new RaftTestCluster(directory, 3)) {
            cluster.start(NODE_1);
            RaftNode candidate = cluster.nodes.get(NODE_1);
            assertThrows(IllegalArgumentException.class, () -> candidate.requestLeader(-1));

            var failedTerm = new AtomicLong();
            var attempt = candidate.requestLeader(1);
            attempt.onFailed(failure -> failedTerm.set(candidate.leadership().term()));
            long firstTerm = await(() -> candidate.leadership().role() == RaftRole.CANDIDATE ? candidate.leadership().term() : null);
            assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, () -> attempt.get(5, TimeUnit.SECONDS)).getCause());
            assertEquals(firstTerm + 1, await(() -> failedTerm.get() == 0 ? null : failedTerm.get()));
        }
    }
}
