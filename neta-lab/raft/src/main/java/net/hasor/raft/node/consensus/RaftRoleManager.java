/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node.consensus;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.raft.model.RaftLeadership;
import net.hasor.raft.model.RaftRole;
import net.hasor.raft.node.PendingOperation;
import net.hasor.raft.node.RaftNodeController;
import net.hasor.raft.transport.model.*;

/** Manages local Raft roles and coordinates election and replication across role changes. */
public final class RaftRoleManager {
    private final RaftNodeController   node;
    private final int                  heartbeatMillis;
    private final long                 quorumWindowNanos;
    private final RaftElection         election;
    private final RaftReplication      replication;
    private final RaftFollowerLog      followerLog;
    private final RaftSnapshotReceiver snapshots;
    private       long                 leaderSince;

    public RaftRoleManager(RaftNodeController node, int heartbeatMillis, int electionMinMillis, int electionMaxMillis) {
        this.node = node;
        this.heartbeatMillis = heartbeatMillis;
        this.quorumWindowNanos = TimeUnit.MILLISECONDS.toNanos(electionMaxMillis);
        int voterCount = node.peerIds().size() + 1;
        int majority = voterCount / 2 + 1;
        this.election = new RaftElection(node, majority, electionMinMillis, electionMaxMillis);
        this.replication = new RaftReplication(node, majority, heartbeatMillis);
        this.followerLog = new RaftFollowerLog(node);
        this.snapshots = new RaftSnapshotReceiver(node);
    }

    public void start() throws IOException {
        node.start(heartbeatMillis, election::resetDeadline, this::receive, this::tick, reason -> {
            snapshots.reset();
            election.failOperation(reason);
        });
    }

    public Future<RaftLeadership> requestElection() {
        return node.control(operation -> {
            if (node.leadership().role() != RaftRole.LEADER) {
                node.rejectNotLeader(operation);
                return;
            }

            if (election.watchOperation(operation, node.term(), false, 0)) {
                becomeFollower(node.term(), null);
                election.resetDeadline();
            }
        });
    }

    public Future<RaftLeadership> requestLeader(int maxRetries) {
        return node.control(operation -> {
            RaftRole role = node.leadership().role();
            boolean joinsCurrentCampaign = role == RaftRole.CANDIDATE && election.canContinueCampaign(System.nanoTime());
            long campaignTerm = joinsCurrentCampaign ? node.term() : node.term() + 1;
            if (!election.watchOperation(operation, campaignTerm, true, maxRetries)) {
                return;
            }

            if (role == RaftRole.LEADER) {
                becomeFollower(node.term(), null);
            }
            if (!joinsCurrentCampaign) {
                startElection();
            }
            if (node.leadership().role() == RaftRole.CANDIDATE) {
                election.requestVotes(this::send);
            }
        });
    }

    public <T> Future<T> submit(byte[] command, LongFunction<T> appliedResult) {
        return submit(command, 0, appliedResult);
    }

    public <T> Future<T> submit(byte[] command, long expectedTerm, LongFunction<T> appliedResult) {
        return node.submit(command, expectedTerm, appliedResult, this::propose);
    }

    private void propose(PendingOperation<?> proposal) throws Exception {
        boolean leader = node.leadership().role() == RaftRole.LEADER;
        long expectedTerm = proposal.expectedTerm();
        boolean termMatches = expectedTerm == 0 || expectedTerm == node.term();
        if (!leader || !termMatches) {
            node.rejectNotLeader(proposal);
            return;
        }
        node.appendProposal(proposal);
        advanceCommit();
        replicate();
    }

    private void tick() throws Exception {
        long now = System.nanoTime();
        election.expireOperation(now);
        if (node.leadership().role() == RaftRole.LEADER) {
            boolean quorumWindowElapsed = now - leaderSince >= quorumWindowNanos;
            if (quorumWindowElapsed && !replication.hasRecentQuorum(now, quorumWindowNanos)) {
                becomeFollower(node.term(), null);
                election.resetDeadline();
                return;
            }
            replicate();
            return;
        }
        if (election.hasTimedOut(now) || election.retryDue(now)) {
            startElection();
        }
        if (node.leadership().role() == RaftRole.CANDIDATE) {
            election.requestVotes(this::send);
        }
    }

    private void startElection() throws Exception {
        election.startElection();
        snapshots.reset();
        node.publishLeadership(RaftRole.CANDIDATE, null);
        if (election.hasMajority()) {
            becomeLeader();
        }
    }

    private void becomeLeader() throws Exception {
        replication.resetProgress();
        // A current-term entry lets the new leader commit any inherited entries safely.
        node.appendEntry(null);
        leaderSince = System.nanoTime();
        node.publishLeadership(RaftRole.LEADER, node.nodeId());
        advanceCommit();
        election.observeLeadership();
        replicate();
    }

    private void becomeFollower(long term, String leader) throws IOException {
        if (term > node.term()) {
            node.saveTerm(term, null);
            election.resetDeadline();
        }
        RaftLeadership leadership = node.leadership();
        boolean termChanged = term != leadership.term();
        boolean leaderChanged = !Objects.equals(leader, leadership.leaderId().orElse(null));
        if (termChanged || leaderChanged || leadership.role() != RaftRole.FOLLOWER) {
            snapshots.reset();
            node.publishLeadership(RaftRole.FOLLOWER, leader);
            election.observeLeadership();
        }
    }

    private RaftRpcResponseDTO receive(RaftMessage message) throws Exception {
        RaftReply reply = handleRequest(message);
        return new RaftRpcResponseDTO(node.term(), reply);
    }

    private RaftReply handleRequest(RaftMessage message) throws Exception {
        RaftRequest request = message.request();
        if (message.term() < node.term()) {
            return new RaftReply(request.kind, false, 0, 0);
        }
        if (request.kind == RaftRpcKind.VOTE) {
            if (message.term() > node.term()) {
                becomeFollower(message.term(), null);
            }
            return election.onRequestVote(message.sender(), (RaftRequest4Vote) request);
        }
        becomeFollower(message.term(), message.sender());
        election.resetDeadline();
        if (request.kind == RaftRpcKind.SNAPSHOT) {
            return snapshots.install((RaftRequest4Snapshot) request);
        }
        RaftReply reply = followerLog.append((RaftRequest4Append) request);
        if (reply.accepted()) {
            snapshots.discardCommittedTransfer();
            node.applyCommitted();
        }
        return reply;
    }

    private void replicate() {
        replication.replicate(System.nanoTime(), this::send);
    }

    private void advanceCommit() throws Exception {
        long newCommit = replication.findCommitIndex();
        if (newCommit > node.commitIndex()) {
            node.saveCommit(newCommit);
            node.applyCommitted();
        }
    }

    private boolean send(String voter, RaftRequest request) {
        long sentTerm = node.term();
        return node.trySend(voter, sentTerm, request, response -> onReply(voter, sentTerm, request, response));
    }

    private void onReply(String voter, long sentTerm, RaftRequest request, RaftRpcResponseDTO response) throws Exception {
        long currentTerm = node.term();
        if (response.term() > currentTerm) {
            becomeFollower(response.term(), null);
            return;
        }
        if (sentTerm != currentTerm || response.term() != sentTerm) {
            return;
        }
        RaftReply reply = response.reply();
        if (request.kind == RaftRpcKind.VOTE) {
            if (node.leadership().role() == RaftRole.CANDIDATE) {
                election.recordVote(voter, reply.accepted());
                if (election.hasMajority()) {
                    becomeLeader();
                }
            }
            return;
        }
        if (node.leadership().role() != RaftRole.LEADER) {
            return;
        }
        replication.onReply(voter, request, reply);
        advanceCommit();
        // The periodic tick also retries rejections, connection failures and RPC timeouts.
        if (reply.accepted()) {
            replicate();
        }
    }

}
