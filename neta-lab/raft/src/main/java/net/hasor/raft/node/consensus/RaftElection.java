/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node.consensus;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import net.hasor.raft.model.RaftLeadership;
import net.hasor.raft.model.RaftRole;
import net.hasor.raft.node.PendingOperation;
import net.hasor.raft.node.RaftNodeController;
import net.hasor.raft.storage.RaftLog;
import net.hasor.raft.transport.model.RaftReply;
import net.hasor.raft.transport.model.RaftRequest4Vote;
import net.hasor.raft.transport.model.RaftRpcKind;

/** Election timer and ballots, owned by the node's Raft thread. */
final class RaftElection {
    private static final int                ELECTION_WAIT_WINDOWS = 4;
    private final        RaftNodeController node;
    private final        List<String>       peerIds;
    private final        int                majority;
    private final        int                electionMinMillis;
    private final        int                electionMaxMillis;
    private final        Set<String>        answered              = new HashSet<>();
    private              long               deadline;
    private              int                granted;

    private PendingOperation<RaftLeadership> pending;
    private long                             operationTerm;
    private long                             operationDeadline;
    private boolean                          campaign;
    private int                              retriesLeft;

    public RaftElection(RaftNodeController node, int majority, int electionMinMillis, int electionMaxMillis) {
        this.node = node;
        this.peerIds = node.peerIds();
        this.majority = majority;
        this.electionMinMillis = electionMinMillis;
        this.electionMaxMillis = electionMaxMillis;
    }

    public void resetDeadline() {
        long waitMillis = ThreadLocalRandom.current().nextLong(electionMinMillis, electionMaxMillis + 1L);
        deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMillis);
    }

    public boolean hasTimedOut(long now) {
        return now - deadline >= 0;
    }

    boolean canContinueCampaign(long now) {
        return !hasTimedOut(now) && canStillWin();
    }

    boolean watchOperation(PendingOperation<RaftLeadership> operation, long term, boolean campaign, int maxRetries) {
        long now = System.nanoTime();
        expireOperation(now);
        if (pending != null) {
            operation.fail(new IllegalStateException("A Raft election operation is already pending on this node"));
            return false;
        }

        pending = operation;
        operationTerm = term;
        operationDeadline = now + ELECTION_WAIT_WINDOWS * TimeUnit.MILLISECONDS.toNanos(electionMaxMillis);
        this.campaign = campaign;
        this.retriesLeft = maxRetries;
        return true;
    }

    void expireOperation(long now) {
        if (pending == null) {
            return;
        }
        if (pending.isCancelled()) {
            failOperation(new CancellationException());
        } else if (campaign && operationTerm != 0 && hasTimedOut(now)) {
            if (!scheduleRetry()) {
                failOperation(new TimeoutException("Raft campaign timed out"));
            }
        } else if (!campaign && now - operationDeadline >= 0) {
            failOperation(new TimeoutException("Raft re-election timed out"));
        }
    }

    private boolean scheduleRetry() {
        if (retriesLeft == 0) {
            return false;
        }
        retriesLeft--;
        operationTerm = 0;
        // Keep the retry deadline even if a different Leader sends heartbeats.
        operationDeadline = deadline;
        return true;
    }

    boolean retryDue(long now) {
        return pending != null && campaign && operationTerm == 0 && now - operationDeadline >= 0;
    }

    void observeLeadership() {
        if (pending == null) {
            return;
        }
        RaftLeadership current = node.leadership();
        if (campaign) {
            if (current.term() == operationTerm && current.role() == RaftRole.LEADER) {
                finishOperation().succeed(current);
            } else if (operationTerm != 0 && (current.term() > operationTerm || current.leaderId().isPresent() && current.term() == operationTerm)) {
                if (!scheduleRetry()) {
                    node.rejectNotLeader(finishOperation());
                }
            }
        } else if (current.term() > operationTerm && current.leaderId().isPresent()) {
            finishOperation().succeed(current);
        }
    }

    void failOperation(Throwable reason) {
        if (pending != null) {
            finishOperation().fail(reason);
        }
    }

    private PendingOperation<RaftLeadership> finishOperation() {
        PendingOperation<RaftLeadership> operation = pending;
        pending = null;
        return operation;
    }

    public void startElection() throws IOException {
        node.saveTerm(node.term() + 1, node.nodeId());
        if (pending != null && campaign && operationTerm == 0) {
            operationTerm = node.term();
        }
        answered.clear();
        granted = 1;
        resetDeadline();
    }

    public void requestVotes(BiConsumer<String, RaftRequest4Vote> send) {
        RaftLog log = node.log();
        long lastIndex = log.lastIndex();
        RaftRequest4Vote request = new RaftRequest4Vote(lastIndex, log.termAt(lastIndex));
        for (String voter : peerIds) {
            if (!answered.contains(voter)) {
                send.accept(voter, request);
            }
        }
    }

    public RaftReply onRequestVote(String candidate, RaftRequest4Vote request) throws IOException {
        RaftLog log = node.log();
        long lastIndex = log.lastIndex();
        long lastTerm = log.termAt(lastIndex);
        boolean newerLogTerm = request.lastTerm > lastTerm;
        boolean sameTermAndNotShorter = request.lastTerm == lastTerm && request.lastIndex >= lastIndex;
        boolean upToDate = newerLogTerm || sameTermAndNotShorter;
        String votedFor = node.votedFor();
        boolean canVoteForCandidate = votedFor == null || candidate.equals(votedFor);
        boolean grant = upToDate && canVoteForCandidate;
        if (grant) {
            if (votedFor == null) {
                node.saveTerm(node.term(), candidate);
            }
            resetDeadline();
        }
        return new RaftReply(RaftRpcKind.VOTE, grant, 0, 0);
    }

    public void recordVote(String voter, boolean accepted) {
        if (answered.add(voter) && accepted) {
            granted++;
        }
        boolean electionInProgress = pending != null && campaign && operationTerm != 0;
        if (electionInProgress && !canStillWin() && !scheduleRetry()) {
            failOperation(new IllegalStateException("Raft campaign cannot obtain a majority"));
        }
    }

    private boolean canStillWin() {
        return granted + peerIds.size() - answered.size() >= majority;
    }

    public boolean hasMajority() {
        return granted >= majority;
    }
}
