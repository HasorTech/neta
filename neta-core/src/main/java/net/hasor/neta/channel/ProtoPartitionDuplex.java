/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.*;
import net.hasor.cobble.ObjectUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.*;
import net.hasor.neta.channel.routing.ProtoPartitionPolicy.ReceivePolicy;

/**
 * Partition duplexer that splits one connection's message stream into multiple partition sub-pipelines by partition key.
 * <p>Unlike {@link ProtoRoutingDuplex}, which selects one branch for the entire connection, this
 * duplexer uses the {@link PartitionKey} returned by {@link ProtoPartitionSelector} to maintain an
 * independent partition sub-pipeline for each key. That lets different logical partitions on the
 * same connection keep their own context, buffers, and processing state.</p>
 * <p>Its core responsibility is to centralize the lifecycle details of partition selection,
 * partition creation, partition reuse, and partition closure inside one protocol node. After a
 * message or event enters, it first determines the partition key, then decides whether the
 * corresponding partition sub-pipeline should be created, and finally hands the data to that
 * partition instance.</p>
 * <p>Partition sub-pipelines are created by the initializer logic supplied through
 * {@link ProtoPartitionBuilder}. Whether creation should be allowed or blocked is decided by
 * {@link ProtoPartitionPolicy}, while the number of active partitions and their close behavior are
 * managed through {@link ProtoPartitionControl}.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-29
 */
public class ProtoPartitionDuplex<IN, OUT> implements ProtoDuplex<IN, IN, OUT, OUT> {
    private static final Logger                            logger          = Logger.getLogger(ProtoPartitionDuplex.class);
    private static final String                            STAGE_QUEUE_KEY = ProtoPartitionDuplex.class.getName();
    private final        ProtoPartitionSelector            selector;
    private final        Map<PartitionKey, PartitionState> partitions;
    private final        ProtoPartitionControl             partitionControl;
    private final        Set<PartitionState>               receiveRecovery = new HashSet<>();
    private final        Set<PartitionState>               sendRecovery    = new LinkedHashSet<>();
    private              ProtoInitializer                  partitionInitializer;
    private              ProtoInitializer                  defaultInitializer;
    private              ProtoPartitionPolicy              partitionPolicy;
    private              PartitionState                    pendingRcv;
    private              PartitionState                    pendingSnd;
    private              boolean                           inputClosing;
    private              boolean                           closeAllRequested;
    private              int                               partitionRcvSize;
    private              int                               partitionSndSize;
    private              ProtoStackChain                   parentChainRoot;
    private              String                            parentStackName;
    private              String                            parentPrevStackName;
    private              String                            parentNextStackName;
    private              boolean                           creationLock;

    public ProtoPartitionDuplex(ProtoPartitionSelector selector) {
        this.selector = Objects.requireNonNull(selector, "selector is null.");
        this.partitions = new LinkedHashMap<>();
        this.partitionPolicy = (a, b, c, d, e) -> ReceivePolicy.Accept;
        this.partitionControl = new ProtoPartitionControl() {
            @Override
            public void lockCreation() {
                creationLock = true;
            }

            @Override
            public void unlockCreation() {
                creationLock = false;
            }

            @Override
            public boolean isLockCreation() {
                return creationLock;
            }

            @Override
            public boolean contains(PartitionKey key) {
                return partitions.containsKey(key);
            }

            @Override
            public boolean finishInput(PartitionKey key) {
                PartitionState state = partitions.get(key);
                if (state == null) {
                    return false;
                }
                state.inboundComplete = true;
                return true;
            }

            @Override
            public boolean isInputFinished(PartitionKey key) {
                PartitionState state = partitions.get(key);
                return state != null && state.inboundComplete;
            }

            @Override
            public boolean requestClose(PartitionKey key) {
                PartitionState state = partitions.get(key);
                if (state == null) {
                    return false;
                }

                state.closeRequested = true;
                return true;
            }

            @Override
            public void requestCloseAll() {
                closeAllRequested = true;
                for (PartitionState state : partitions.values()) {
                    state.closeRequested = true;
                }
            }

            @Override
            public boolean isClose(PartitionKey key) {
                PartitionState state = partitions.get(key);
                return state != null && state.closeRequested;
            }

            @Override
            public boolean closePartition(PartitionKey key) {
                return forceClosePartitionState(key);
            }

            @Override
            public void closeAllPartitions() {
                forceCloseAllPartitionStates();
            }

            @Override
            public Collection<PartitionKey> partitionKeys() {
                return new ArrayList<PartitionKey>(partitions.keySet());
            }

            @Override
            public int partitionSize() {
                return partitions.size();
            }

            @Override
            public boolean fireEvent(PartitionKey key, SoEvent event, boolean isRcv) throws Throwable {
                Objects.requireNonNull(event, "event is null.");
                PartitionState state = partitions.get(key);
                if (state == null) {
                    return false;
                }

                try {
                    return state.onEvent(event, isRcv);
                } finally {
                    commitRequestedClosures();
                }
            }
        };
    }

    public ProtoPartitionControl getControl() {
        return this.partitionControl;
    }

    public void configDuplexer(ProtoPartitionPolicy policy, ProtoInitializer partitionInitializer, ProtoInitializer defaultInitializer) {
        if (policy != null) {
            this.partitionPolicy = policy;
        }

        this.partitionInitializer = partitionInitializer;
        this.defaultInitializer = defaultInitializer;
    }

    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
        if (!(context instanceof ProtoContextService parentCtx)) {
            throw new IllegalStateException("ProtoPartitionDuplex requires ProtoContextService.");
        }

        this.partitionRcvSize = rcvSize;
        this.partitionSndSize = sndSize;
        this.parentChainRoot = parentCtx.getChainRoot();
        this.parentStackName = name;
        this.parentPrevStackName = this.parentChainRoot.findPreviousStack(name);
        this.parentNextStackName = this.parentChainRoot.findNextStack(name);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
        if (isRcv && event.getData() instanceof SoInputCloseEvent inputClose) {
            inputClose.defer();
            this.inputClosing = true;
            return false;
        }

        PartitionKey routeKey = this.selector.route(context, PartitionDataKind.Event, event);
        if (routeKey == null) {
            this.commitRequestedClosures();
            return true;
        }

        if (this.shouldDropForLockedPartition(routeKey)) {
            this.commitRequestedClosures();
            return false;
        }

        PartitionState state = this.ensurePartitionState(context, routeKey, PartitionDataKind.Event, event);
        boolean propagate = state != null ? state.onEvent(event, isRcv) : this.isDefaultPartitionKey(routeKey);
        this.commitRequestedClosures();
        return propagate;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,//
            ProtoRcvQueue<IN> rcvUp, ProtoSndQueue<IN> rcvDown,      //
            ProtoRcvQueue<OUT> sndUp, ProtoSndQueue<OUT> sndDown) throws Throwable {

        if (!isRcv) {
            this.processSendMessages(context, sndUp, sndDown);
            this.commitRequestedClosures();
            return ProtoStatus.Next;
        }

        if (this.pendingRcv != null) {
            if (!this.pendingRcv.flushTo(rcvDown)) {
                return ProtoStatus.Next;
            }
            this.pendingRcv = null;
        }

        ProtoStatus recovery = this.recoverReceive((ProtoContextService) context, rcvDown, sndDown);
        if (recovery != null) {
            return recovery;
        }

        this.commitRequestedClosures();

        while (rcvUp.hasMore() && rcvDown.hasSlot()) {
            IN message = rcvUp.peekMessage();
            if (message == null) {
                rcvUp.skipMessage(1);
                continue;
            }

            PartitionKey routeKey = this.selector.route(context, PartitionDataKind.Message, message);
            if (routeKey == null) {
                this.passThroughMessages(context, rcvUp, rcvDown, null);
                continue;
            }
            if (this.shouldDropForLockedPartition(routeKey)) {
                this.dropUnmatchedMessages(context, rcvUp, routeKey);
                continue;
            }

            PartitionState state = this.ensurePartitionState(context, routeKey, PartitionDataKind.Message, message);
            if (state == null) {
                if (this.isDefaultPartitionKey(routeKey)) {
                    this.passThroughMessages(context, rcvUp, rcvDown, routeKey);
                    this.commitRequestedClosures();
                } else {
                    rcvUp.skipMessage(1);
                }
                continue;
            }

            int capacity = Math.min(rcvDown.slotSize(), state.chainRoot.rcvUpSlotSize());
            if (capacity <= 0) {
                return ProtoStatus.Next;
            }

            ProtoRcvQueueView<IN> stagedMessages = this.collectBatchMessages(context, rcvUp, capacity, routeKey);
            if (stagedMessages == null) {
                continue;
            }

            state.process(stagedMessages);
            if (!state.flushTo(rcvDown)) {
                this.pendingRcv = state;
                return ProtoStatus.Next;
            }

            this.commitRequestedClosures();
        }

        this.commitRequestedClosures();
        if (this.inputClosing && !rcvUp.hasMore()) {
            return this.finishInput(context, rcvDown, sndDown);
        }
        return ProtoStatus.Next;
    }

    private ProtoStatus recoverReceive(ProtoContextService context, ProtoSndQueue<IN> rcvDown, ProtoSndQueue<OUT> sndDown) throws Throwable {
        collectRecovery(context, true, this.receiveRecovery);
        if (this.receiveRecovery.isEmpty()) {
            return null;
        }

        // Visit in creation order. A callback can close a sibling or reuse its key.
        // Keep blocked and unvisited instances until the parent has output space again.
        for (PartitionState state : new ArrayList<>(this.partitions.values())) {
            if (!this.receiveRecovery.contains(state)) {
                continue;
            }
            if (!state.flushTo(rcvDown) || !state.flushSndTo(sndDown)) {
                return ProtoStatus.Next;
            }

            this.receiveRecovery.remove(state);
            ProtoStatus status = state.process(null);
            if (status == ProtoStatus.Abort) {
                return status;
            }
            if (!state.flushTo(rcvDown) || !state.flushSndTo(sndDown)) {
                this.receiveRecovery.add(state);
                return ProtoStatus.Next;
            }
        }
        return null;
    }

    private ProtoStatus finishInput(ProtoContext context, ProtoSndQueue<IN> rcvDown, ProtoSndQueue<OUT> sndDown) throws Throwable {
        // Finish each child pipeline before publishing the parent input-close event.
        for (PartitionState state : new ArrayList<>(this.partitions.values())) {
            if (!state.flushTo(rcvDown) || !state.flushSndTo(sndDown)) {
                return ProtoStatus.Next;
            }

            ChainResult result = state.processInputClosed();
            boolean drained = state.flushTo(rcvDown) & state.flushSndTo(sndDown);
            if (result.getError() != null) {
                throw result.getError();
            }
            if (result.getStatus() == ProtoStatus.Abort) {
                return ProtoStatus.Abort;
            }
            if (!drained || !state.chainRoot.isInputComplete()) {
                return ProtoStatus.Next;
            }
        }

        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        return ProtoStatus.Next;
    }

    private void collectRecovery(ProtoContextService context, boolean receive, Set<PartitionState> targets) {
        if (context.hasRecovery(receive, this)) {
            for (var entry : this.partitions.entrySet()) {
                if (context.hasRecovery(receive, this, entry.getKey().getKey())) {
                    targets.add(entry.getValue());
                }
            }
        }
    }

    private void processSendMessages(ProtoContext context, ProtoRcvQueue<OUT> sndUp, ProtoSndQueue<OUT> sndDown) throws Throwable {
        // Remember which children ran out of slots even if the parent is still full this round.
        var service = (ProtoContextService) context;
        collectRecovery(service, false, this.sendRecovery);
        if (sndDown.slotSize() <= 0) {
            return;
        }

        if (this.pendingSnd != null) {
            if (!this.pendingSnd.flushSndTo(sndDown)) {
                return;
            }
            this.pendingSnd = null;
        }

        if (service.isClosingOutput()) {
            this.sendRecovery.addAll(this.partitions.values());
        }
        while (!this.sendRecovery.isEmpty()) {
            PartitionState state = this.sendRecovery.iterator().next();
            if (!state.flushSndTo(sndDown) || !sndDown.hasSlot()) {
                return;
            }

            // Resume the encoder without consuming another application message.
            this.sendRecovery.remove(state);
            state.processSend(null);
            if (!state.flushSndTo(sndDown)) {
                this.pendingSnd = state;
                return;
            }
        }

        while (sndUp.hasMore() && sndDown.slotSize() > 0) {
            OUT message = sndUp.peekMessage();
            if (message == null) {
                sndUp.skipMessage(1);
                continue;
            }

            PartitionKey routeKey = this.selector.route(context, PartitionDataKind.Message, message);
            PartitionState state = routeKey == null ? null : this.ensurePartitionState(context, routeKey, PartitionDataKind.Message, message);
            if (state == null) {
                if (routeKey != null && !this.isDefaultPartitionKey(routeKey)) {
                    sndUp.skipMessage(1);
                } else if (!sndDown.offerMessage(sndUp.takeMessage())) {
                    throw new IllegalStateException("ProtoPartitionDuplex failed to pass through send messages.");
                }
                continue;
            }

            state.processSend(sndUp.takeMessage());
            if (!state.flushSndTo(sndDown)) {
                this.pendingSnd = state;
                return;
            }
        }
    }

    boolean hasActiveCallbacks() {
        for (PartitionState state : this.partitions.values()) {
            if (state.chainRoot.hasActiveCallbacks(state.context)) {
                return true;
            }
        }
        return false;
    }

    boolean hasQueuedReceive() {
        for (PartitionState state : this.partitions.values()) {
            if (state.chainRoot.hasQueuedReceive()) {
                return true;
            }
        }
        return false;
    }

    boolean hasQueuedSend() {
        for (PartitionState state : this.partitions.values()) {
            if (!state.pendingSnd.isEmpty() || state.chainRoot.hasQueuedSend()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void onClose(ProtoContext context) {
        this.forceCloseAllPartitionStates();
    }

    private void passThroughMessages(ProtoContext context, ProtoRcvQueue<IN> rcvUp, ProtoSndQueue<IN> rcvDown, PartitionKey expectedKey) {
        int batchLimit = Math.min(rcvUp.queueSize(), rcvDown.slotSize());
        ProtoRcvQueueView<IN> stagedMessages = this.collectMatchedMessages(context, rcvUp, batchLimit, expectedKey);
        if (stagedMessages != null && !rcvDown.offerMessage(stagedMessages.takeMessage(-1))) {
            throw new IllegalStateException("ProtoPartitionDuplex failed to pass through unmatched messages.");
        }
    }

    private void dropUnmatchedMessages(ProtoContext context, ProtoRcvQueue<IN> rcvUp, PartitionKey key) throws Throwable {
        ProtoRcvQueueView<IN> stagedMessages = this.collectBatchMessages(context, rcvUp, rcvUp.queueSize(), key);
        if (stagedMessages == null) {
            return;
        }

        List<IN> unmatchedMessages = stagedMessages.takeMessage(-1);
        PartitionUnmatchedEvent unmatchedEvent = new PartitionUnmatchedEvent(key, unmatchedMessages);

        try {
            context.fireEvent(PartitionUnmatchedEvent.class, unmatchedEvent);
        } finally {
            unmatchedEvent.release();
        }
    }

    private PartitionState ensurePartitionState(ProtoContext context, PartitionKey key, PartitionDataKind kind, Object trigger) throws Throwable {
        PartitionState state = this.partitions.get(key);
        if (state != null) {
            return state;
        }

        boolean isDefault = this.isDefaultPartitionKey(key);
        ProtoInitializer initializer = isDefault ? this.defaultInitializer : this.partitionInitializer;
        if (initializer == null || this.creationLock) {
            return null;
        }
        if (!isDefault) {
            ReceivePolicy policy = this.partitionPolicy.newPartition(context, this.partitionControl, key, kind, trigger);
            if (policy == ReceivePolicy.Drop) {
                return null;
            }
            if (policy == ReceivePolicy.Reject) {
                throw new IllegalStateException("rejected the trigger by policy.");
            }
        }

        ProtoContextService branch = new ProtoContextService((ProtoContextService) context, this.partitionRcvSize, this.partitionSndSize, this.parentPrevStackName, this.parentNextStackName);
        branch.context(PartitionKey.class, key);
        branch.setupRecovery(this, key.getKey());
        initializer.config(branch);

        ProtoStackChain chain = branch.getChainRoot();
        if (isDefault && chain.isEmpty()) {
            logger.warn("[PARTITION] channel=" + context.getChannel().getChannelId() + " default partition initializer an empty " + kind + " will pass through.");
            return null;
        }
        chain.onInit(branch);
        chain.onActive(branch);
        state = new PartitionState(branch);
        this.partitions.put(key, state);
        return state;
    }

    private ProtoRcvQueueView<IN> collectBatchMessages(ProtoContext context, ProtoRcvQueue<IN> rcvUp, int downstreamSlotSize, PartitionKey key) {
        int batchLimit = this.partitionRcvSize <= 0 ? 1 : Math.min(rcvUp.queueSize(), this.partitionRcvSize);
        return this.collectMatchedMessages(context, rcvUp, Math.min(batchLimit, downstreamSlotSize), key);
    }

    private ProtoRcvQueueView<IN> collectMatchedMessages(ProtoContext context, ProtoRcvQueue<IN> sourceQueue, int batchLimit, PartitionKey expectedKey) {
        if (batchLimit <= 0) {
            return null;
        }

        int acceptedCount = 0;
        while (acceptedCount < batchLimit && sourceQueue.hasMore()) {
            IN item = sourceQueue.peekMessage();
            if (item == null) {
                sourceQueue.skipMessage(1);
                continue;
            }

            PartitionKey itemKey = this.selector.route(context, PartitionDataKind.Message, item);
            if (!ObjectUtils.equals(expectedKey, itemKey)) {
                break;
            }

            sourceQueue.drainToQueue(STAGE_QUEUE_KEY, 1);
            acceptedCount++;
        }

        return acceptedCount <= 0 ? null : sourceQueue.queueView(STAGE_QUEUE_KEY);
    }

    private boolean isDefaultPartitionKey(PartitionKey key) {
        return ObjectUtils.equals(PartitionKey.defaultKey(), key);
    }

    private boolean shouldDropForLockedPartition(PartitionKey key) {
        if (!this.creationLock || this.partitions.containsKey(key)) {
            return false;
        }
        return this.isDefaultPartitionKey(key) ? this.defaultInitializer != null : this.partitionInitializer != null;
    }

    private boolean forceClosePartitionState(PartitionKey key) {
        PartitionState removed = this.partitions.remove(key);
        if (removed == null) {
            return false;
        }

        if (removed == this.pendingRcv) {
            this.pendingRcv = null;
        }
        if (removed == this.pendingSnd) {
            this.pendingSnd = null;
        }
        this.receiveRecovery.remove(removed);
        this.sendRecovery.remove(removed);

        removed.close();
        return true;
    }

    private void forceCloseAllPartitionStates() {
        for (PartitionState state : new ArrayList<>(this.partitions.values())) {
            state.close();
        }

        this.partitions.clear();
        this.pendingRcv = null;
        this.receiveRecovery.clear();
        this.sendRecovery.clear();
        this.pendingSnd = null;
        this.closeAllRequested = false;
    }

    private void commitRequestedClosures() {
        if (this.partitions.isEmpty()) {
            this.closeAllRequested = false;
            return;
        }

        List<Map.Entry<PartitionKey, PartitionState>> readyToClose = null;
        Boolean parentPending = null;
        for (Map.Entry<PartitionKey, PartitionState> entry : this.partitions.entrySet()) {
            PartitionState state = entry.getValue();
            // During a drain, queued parent messages can still create another partition.
            if (this.closeAllRequested) {
                state.closeRequested = true;
            }
            if (!state.canCommitClose()) {
                continue;
            }

            // Without a known boundary, upstream queues may still contain this key.
            if (!state.inboundComplete) {
                if (parentPending == null) {
                    parentPending = this.parentChainRoot.hasQueuedReceiveBefore(this.parentStackName);
                }
                if (parentPending) {
                    continue;
                }
            }
            if (readyToClose == null) {
                readyToClose = new ArrayList<>();
            }
            readyToClose.add(Map.entry(entry.getKey(), state));
        }

        if (readyToClose == null) {
            return;
        }
        for (Map.Entry<PartitionKey, PartitionState> entry : readyToClose) {
            // A preceding onClose callback may already have replaced this key.
            if (this.partitions.get(entry.getKey()) == entry.getValue()) {
                this.forceClosePartitionState(entry.getKey());
            }
        }

        if (this.partitions.isEmpty()) {
            this.closeAllRequested = false;
        }
    }

    private final class PartitionState {
        private final ProtoContextService context;
        private final ProtoStackChain     chainRoot;
        private final Deque<Object>       pendingSnd;
        private       boolean             closeRequested;
        private       boolean             inboundComplete;

        private PartitionState(ProtoContextService context) {
            this.context = context;
            this.chainRoot = context.getChainRoot();
            this.pendingSnd = new ArrayDeque<>();
        }

        private ProtoStatus process(ProtoRcvQueueView<?> messages) throws Throwable {
            List<?> batchMessages = messages == null ? null : messages.takeMessage(-1);
            if (batchMessages != null && batchMessages.isEmpty()) {
                return ProtoStatus.Next;
            }

            ChainResult result = this.chainRoot.onRcv(this.context, null, batchMessages == null ? null : batchMessages.toArray(), null);
            this.addPendingSnd(result.takeData());
            if (result.getError() != null) {
                throw result.getError();
            }
            return result.getStatus();
        }

        private boolean flushTo(ProtoSndQueue<IN> finalOutput) {
            ProtoQueue<Object> branchTailRcvDown = (ProtoQueue<Object>) this.chainRoot.getTailRcvDown();
            int pendingSize = branchTailRcvDown.queueSize();
            if (pendingSize <= 0) {
                return true;
            }

            int flushCount = Math.min(pendingSize, finalOutput.slotSize());
            if (flushCount <= 0) {
                return false;
            }

            boolean wasFull = branchTailRcvDown.wasFull();
            Object[] flushArray = branchTailRcvDown.takeMessageToArray(flushCount);
            if (!finalOutput.offerMessage((List<IN>) Arrays.asList(flushArray))) {
                throw new IllegalStateException("ProtoPartitionDuplex failed to flush partition output.");
            }

            if (wasFull) {
                this.chainRoot.fireRcvRecover();
            }

            return branchTailRcvDown.queueSize() == 0;
        }

        private void processSend(Object message) throws Throwable {
            ChainResult result = this.chainRoot.onSnd(this.context, null, message == null ? null : new Object[] { message }, null);
            this.addPendingSnd(result.takeData());
            if (result.getError() != null) {
                throw result.getError();
            }
        }

        private ChainResult processInputClosed() throws Throwable {
            ChainResult result = this.chainRoot.endInput(this.context);
            this.addPendingSnd(result.takeData());
            return result;
        }

        private void addPendingSnd(Object[] data) {
            if (data == null) {
                return;
            }
            for (Object item : data) {
                this.pendingSnd.addLast(item);
            }
        }

        private boolean flushSndTo(ProtoSndQueue<OUT> finalOutput) {
            int flushCount = Math.min(this.pendingSnd.size(), finalOutput.slotSize());
            if (flushCount <= 0) {
                return this.pendingSnd.isEmpty();
            }

            for (int i = 0; i < flushCount; i++) {
                Object item = this.pendingSnd.removeFirst();
                if (!finalOutput.offerMessage((OUT) item)) {
                    throw new IllegalStateException("ProtoPartitionDuplex failed to flush partition send output.");
                }
            }

            return this.pendingSnd.isEmpty();
        }

        private boolean onEvent(SoEvent event, boolean isRcv) throws Throwable {
            return isRcv ? this.chainRoot.onRcvEvent(this.context, null, event) : this.chainRoot.onSndEvent(this.context, null, event);
        }

        private boolean canCommitClose() {
            // A deferred EOF still owns the partition even when both queues are empty.
            return this.closeRequested && this.pendingSnd.isEmpty() && !this.chainRoot.hasActiveCallbacks(this.context) && !this.chainRoot.hasPendingReceive() && !this.chainRoot.hasQueuedSend();
        }

        private void close() {
            this.chainRoot.onClose(this.context);
            while (!this.pendingSnd.isEmpty()) {
                SoUtils.release(this.pendingSnd.removeFirst());
            }
        }
    }

}
