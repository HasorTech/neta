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
    private boolean inputClosing;

    private static final Logger                            logger          = Logger.getLogger(ProtoPartitionDuplex.class);
    private static final String                            STAGE_QUEUE_KEY = ProtoPartitionDuplex.class.getName();
    private final        ProtoPartitionSelector            selector;
    private final        Map<PartitionKey, PartitionState> partitions;
    private final        ProtoPartitionControl             partitionControl;
    private final        String                            recoveryOwnerId;
    private              ProtoInitializer                  partitionInitializer;
    private              ProtoInitializer                  defaultInitializer;
    private              ProtoPartitionPolicy              partitionPolicy;
    private              PartitionKey                      pendingPartitionKey;
    private              boolean                           pendingPartition;
    private              boolean                           pendingReceiveRecovery;
    private              PartitionKey                      pendingSndPartitionKey;
    private              boolean                           pendingSndPartition;
    private              boolean                           closeAllRequested;
    private              int                               partitionRcvSize;
    private              int                               partitionSndSize;
    private              ProtoStackChain                   parentChainRoot;
    private              String                            parentStackName;
    private              String                            parentPrevStackName;
    private              String                            parentNextStackName;
    private              boolean                           creationLock;

    public ProtoPartitionDuplex(ProtoPartitionSelector selector) {
        String ownerSuffix = Integer.toHexString(System.identityHashCode(this));
        this.selector = Objects.requireNonNull(selector, "selector is null.");
        this.partitions = new LinkedHashMap<>();
        this.recoveryOwnerId = "partition@" + ownerSuffix;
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
                return requestClosePartitionState(key);
            }

            @Override
            public void requestCloseAll() {
                requestCloseAllPartitionStates();
            }

            @Override
            public boolean isClose(PartitionKey key) {
                PartitionState state = partitions.get(key);
                return state != null && state.isClose();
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

    private boolean handlePolicy(ReceivePolicy policy) {
        if (policy == null || policy == ReceivePolicy.Accept) {
            return true;
        } else if (policy == ReceivePolicy.Drop) {
            return false;
        } else if (policy == ReceivePolicy.Reject) {
            throw new IllegalStateException("rejected the trigger by policy.");
        } else {
            throw new IllegalStateException("Unknown ReceivePolicy: " + policy);
        }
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
        this.parentPrevStackName = parentCtx.getChainRoot().findPreviousStack(name);
        this.parentNextStackName = parentCtx.getChainRoot().findNextStack(name);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
        if (isRcv && event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            this.inputClosing = true;
            return false;
        }

        PartitionKey routeKey = this.selector.route(context, PartitionDataKind.Event, event);
        if (routeKey == null) {
            this.commitRequestedClosures();
            return true;
        }

        PartitionState state;
        if (this.isDefaultPartitionKey(routeKey)) {
            if (this.partitions.containsKey(routeKey)) {
                state = this.partitions.get(routeKey);
            } else if (this.defaultInitializer == null) {
                this.commitRequestedClosures();
                return true;
            } else if (this.creationLock) {
                this.commitRequestedClosures();
                return false;
            } else {
                state = this.ensureDefaultPartitionState(context, PartitionDataKind.Event, event);
            }
        } else {
            state = this.ensurePartitionState(context, routeKey, PartitionDataKind.Event, event);
        }

        if (state != null) {
            boolean result = state.onEvent(event, isRcv);
            this.commitRequestedClosures();
            return result;
        } else {
            this.commitRequestedClosures();
            return this.isDefaultPartitionKey(routeKey);
        }
    }

    private ProtoStatus processMessage(ProtoContext context, boolean isRcv,//
            ProtoRcvQueue<IN> rcvUp, ProtoSndQueue<IN> rcvDown,      //
            ProtoRcvQueue<OUT> sndUp, ProtoSndQueue<OUT> sndDown) throws Throwable {

        if (!isRcv) {
            this.processSendMessages(context, sndUp, sndDown);
            this.commitRequestedClosures();
            return ProtoStatus.Next;
        }

        if (!this.flushPendingOutput(rcvDown)) {
            return ProtoStatus.Next;
        }

        ProtoStatus recovery = this.recoverReceive((ProtoContextService) context, rcvDown, sndDown);
        if (recovery != null) {
            return recovery;
        }

        this.commitRequestedClosures();

        if (!rcvUp.hasMore()) {
            return ProtoStatus.Next;
        }

        if (rcvDown.slotSize() <= 0) {
            return ProtoStatus.Next;
        }

        while (rcvUp.hasMore()) {
            IN message = rcvUp.peekMessage();
            if (message == null) {
                rcvUp.skipMessage(1);
                continue;
            }

            PartitionKey routeKey = this.selector.route(context, PartitionDataKind.Message, message);
            if (routeKey == null) {
                if (!this.passThroughUnmatchedMessages(context, rcvUp, rcvDown)) {
                    return ProtoStatus.Next;
                }
                continue;
            }

            if (isDefaultPartitionKey(routeKey)) {
                if (this.shouldDropForLockedDefaultPartition(routeKey)) {
                    this.dropUnmatchedMessages(context, rcvUp, routeKey);
                    continue;
                }
                if (!this.processDefaultMessage(context, rcvUp, rcvDown)) {
                    return ProtoStatus.Next;
                }

                // The default handler may have finished a sibling. The next key can be blocked.
                this.commitRequestedClosures();
                continue;
            }

            if (this.shouldDropForLockedPartition(routeKey)) {
                this.dropUnmatchedMessages(context, rcvUp, routeKey);
                continue;
            }

            PartitionState state = this.ensurePartitionState(context, routeKey, PartitionDataKind.Message, message);
            if (state == null) {
                rcvUp.skipMessage(1);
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
                this.pendingPartitionKey = routeKey;
                this.pendingPartition = true;
                return ProtoStatus.Next;
            }

            this.commitRequestedClosures();
        }

        this.commitRequestedClosures();
        return ProtoStatus.Next;
    }

    private ProtoStatus recoverReceive(ProtoContextService context, ProtoSndQueue<IN> rcvDown, ProtoSndQueue<OUT> sndDown) throws Throwable {
        if (!this.pendingReceiveRecovery && !context.hasRecovery(true, this.recoveryOwnerId)) {
            return null;
        }

        boolean pending = false;
        for (Map.Entry<PartitionKey, PartitionState> entry : this.partitions.entrySet()) {
            PartitionState state = entry.getValue();
            state.receiveRecovery |= context.hasRecovery(true, this.recoveryOwnerId, entry.getKey().getKey());
            pending |= state.receiveRecovery;
        }

        this.pendingReceiveRecovery = pending;
        if (!pending) {
            return null;
        }

        // Callbacks may close partitions; unvisited recovery flags survive blocked output.
        for (PartitionState state : new ArrayList<>(this.partitions.values())) {
            if (!state.receiveRecovery) {
                continue;
            }
            if (!state.flushTo(rcvDown) || !state.flushSndTo(sndDown)) {
                return ProtoStatus.Next;
            }

            state.receiveRecovery = false;
            ProtoStatus status = state.process(null);
            if (status == ProtoStatus.Abort) {
                return status;
            }
            if (!state.flushTo(rcvDown) || !state.flushSndTo(sndDown)) {
                state.receiveRecovery = true;
                return ProtoStatus.Next;
            }
        }

        this.pendingReceiveRecovery = false;
        return null;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,//
            ProtoRcvQueue<IN> rcvUp, ProtoSndQueue<IN> rcvDown,      //
            ProtoRcvQueue<OUT> sndUp, ProtoSndQueue<OUT> sndDown) throws Throwable {
        if (!(isRcv && this.inputClosing)) {
            return this.processMessage(context, isRcv, rcvUp, rcvDown, sndUp, sndDown);
        }

        ProtoStatus status = this.processMessage(context, true, rcvUp, rcvDown, sndUp, sndDown);
        if (status == ProtoStatus.Abort || status == ProtoStatus.Retry) {
            return status;
        }
        if (rcvUp.hasMore() || this.pendingPartition) {
            return ProtoStatus.Next;
        }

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

    private void processSendMessages(ProtoContext context, ProtoRcvQueue<OUT> sndUp, ProtoSndQueue<OUT> sndDown) throws Throwable {
        if (sndDown.slotSize() <= 0) {
            return;
        }

        if (!this.flushPendingSndOutput(sndDown)) {
            return;
        }

        if (((ProtoContextService) context).isClosingOutput()) {
            for (PartitionState state : new ArrayList<>(this.partitions.values())) {
                if (!state.flushSndTo(sndDown) || !sndDown.hasSlot()) {
                    return;
                }

                state.processSend(null);
                if (!state.flushSndTo(sndDown)) {
                    return;
                }
            }
        }

        while (sndUp.hasMore() && sndDown.slotSize() > 0) {
            OUT message = sndUp.peekMessage();
            if (message == null) {
                sndUp.skipMessage(1);
                continue;
            }

            PartitionKey routeKey = this.selector.route(context, PartitionDataKind.Message, message);
            if (routeKey == null) {
                if (!sndDown.offerMessage(sndUp.takeMessage())) {
                    throw new IllegalStateException("ProtoPartitionDuplex failed to pass through send messages.");
                }
                continue;
            }

            if (this.isDefaultPartitionKey(routeKey)) {
                PartitionState defaultState = this.ensureDefaultPartitionState(context, PartitionDataKind.Message, message);
                if (defaultState == null) {
                    if (!sndDown.offerMessage(sndUp.takeMessage())) {
                        throw new IllegalStateException("ProtoPartitionDuplex failed to pass through default send messages.");
                    }
                    continue;
                }

                OUT outbound = sndUp.takeMessage();
                defaultState.processSend(outbound);
                if (!defaultState.flushSndTo(sndDown)) {
                    this.pendingSndPartition = true;
                    this.pendingSndPartitionKey = routeKey;
                    return;
                }

                continue;
            }

            if (this.shouldDropForLockedPartition(routeKey)) {
                sndUp.skipMessage(1);
                continue;
            }

            PartitionState state = this.ensurePartitionState(context, routeKey, PartitionDataKind.Message, message);
            if (state == null) {
                sndUp.skipMessage(1);
                continue;
            }

            OUT outbound = sndUp.takeMessage();
            state.processSend(outbound);
            if (!state.flushSndTo(sndDown)) {
                this.pendingSndPartition = true;
                this.pendingSndPartitionKey = routeKey;
                return;
            }
        }
    }

    boolean hasActiveCallbacks() {
        for (PartitionState state : this.partitions.values()) {
            if (state.activeCalls != 0 || state.chainRoot.hasActiveCallbacks(state.context)) {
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

    private boolean flushPendingSndOutput(ProtoSndQueue<OUT> sndDown) {
        if (!this.pendingSndPartition) {
            return true;
        }

        PartitionState state = this.partitions.get(this.pendingSndPartitionKey);
        if (state == null) {
            this.pendingSndPartitionKey = null;
            this.pendingSndPartition = false;
            return true;
        }

        if (!state.flushSndTo(sndDown)) {
            return false;
        }

        this.pendingSndPartitionKey = null;
        this.pendingSndPartition = false;
        return true;
    }

    private <M> ProtoRcvQueueView<M> collectLeadingMessages(ProtoRcvQueue<M> sourceQueue, int batchLimit, String stagingKey) {
        if (batchLimit <= 0) {
            return null;
        }

        int acceptedCount = 0;
        while (acceptedCount < batchLimit && sourceQueue.hasMore()) {
            M item = sourceQueue.peekMessage();
            if (item == null) {
                sourceQueue.skipMessage(1);
                continue;
            }

            sourceQueue.drainToQueue(stagingKey, 1);
            acceptedCount++;
        }

        return acceptedCount <= 0 ? null : sourceQueue.queueView(stagingKey);
    }

    @Override
    public void onClose(ProtoContext context) {
        this.forceCloseAllPartitionStates();
    }

    private ProtoContextService configurePartition(PartitionKey routeKey, ProtoContext parentContext, ProtoInitializer initializer) throws Throwable {
        if (!(parentContext instanceof ProtoContextService parent)) {
            throw new IllegalStateException("ProtoPartitionDuplex requires ProtoContextService.");
        }

        ProtoContextService branch = new ProtoContextService(parent, this.partitionRcvSize, this.partitionSndSize, this.parentPrevStackName, this.parentNextStackName);
        if (routeKey != null) {
            branch.context(PartitionKey.class, routeKey);
            branch.setupRecovery(this.recoveryOwnerId, routeKey.getKey());
        }

        initializer.config(branch);
        return branch;
    }

    private PartitionState startPartition(ProtoContextService branch) throws Throwable {
        ProtoStackChain chain = branch.getChainRoot();
        chain.onInit(branch);
        chain.onActive(branch);
        return new PartitionState(branch);
    }

    private boolean flushPendingOutput(ProtoSndQueue<IN> rcvDown) {
        if (!this.pendingPartition) {
            return true;
        }

        PartitionState state = this.partitions.get(this.pendingPartitionKey);
        if (state == null) {
            this.pendingPartitionKey = null;
            this.pendingPartition = false;
            return true;
        }

        if (!state.flushTo(rcvDown)) {
            return false;
        }

        this.pendingPartitionKey = null;
        this.pendingPartition = false;
        return true;
    }

    private boolean processDefaultMessage(ProtoContext context, ProtoRcvQueue<IN> rcvUp, ProtoSndQueue<IN> rcvDown) throws Throwable {
        PartitionKey defaultKey = PartitionKey.defaultKey();
        PartitionState state = this.ensureDefaultPartitionState(context, PartitionDataKind.Message, rcvUp.peekMessage());
        if (state == null) {
            return this.passThroughMessages(context, rcvUp, rcvDown, defaultKey);
        }

        int capacity = Math.min(rcvDown.slotSize(), state.chainRoot.rcvUpSlotSize());
        if (capacity <= 0) {
            return false;
        }

        ProtoRcvQueueView<IN> stagedMessages = this.collectBatchMessages(context, rcvUp, capacity, defaultKey);
        if (stagedMessages == null) {
            return true;
        }

        state.process(stagedMessages);
        if (!state.flushTo(rcvDown)) {
            this.pendingPartition = true;
            this.pendingPartitionKey = defaultKey;
            return false;
        }

        return true;
    }

    private boolean passThroughUnmatchedMessages(ProtoContext context, ProtoRcvQueue<IN> rcvUp, ProtoSndQueue<IN> rcvDown) {
        return this.passThroughMessages(context, rcvUp, rcvDown, null);
    }

    private boolean passThroughMessages(ProtoContext context, ProtoRcvQueue<IN> rcvUp, ProtoSndQueue<IN> rcvDown, PartitionKey expectedKey) {
        int batchLimit = Math.min(rcvUp.queueSize(), Math.max(1, rcvDown.slotSize()));
        ProtoRcvQueueView<IN> stagedMessages = this.collectMatchedMessages(context, rcvUp, batchLimit, expectedKey, STAGE_QUEUE_KEY);
        if (stagedMessages == null) {
            return true;
        }

        if (!rcvDown.offerMessage(stagedMessages.takeMessage(-1))) {
            throw new IllegalStateException("ProtoPartitionDuplex failed to pass through unmatched messages.");
        }

        return true;
    }

    private void dropUnmatchedMessages(ProtoContext context, ProtoRcvQueue<IN> rcvUp, PartitionKey key) throws Throwable {
        ProtoRcvQueueView<IN> stagedMessages = this.collectDroppedMessages(context, rcvUp, key);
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

        ProtoInitializer initializer = this.isDefaultPartitionKey(key) ? this.defaultInitializer : this.partitionInitializer;
        if (initializer == null) {
            return null;
        }

        if (this.creationLock) {
            String keyText = this.isDefaultPartitionKey(key) ? "<default>" : String.valueOf(key);
            logger.warn("[PARTITION] channel=" + context.getChannel().getChannelId() + " skip creating new partition " + keyText + " while partition creation is lock.");
            return null;
        }

        if (!this.isDefaultPartitionKey(key)) {
            ReceivePolicy policy = this.partitionPolicy.newPartition(context, this.partitionControl, key, kind, trigger);
            if (!this.handlePolicy(policy)) {
                return null;
            }
        }

        ProtoContextService branch = this.configurePartition(key, context, initializer);
        state = this.startPartition(branch);
        this.partitions.put(key, state);
        return state;
    }

    private PartitionState ensureDefaultPartitionState(ProtoContext context, PartitionDataKind kind, Object trigger) throws Throwable {
        PartitionKey defaultKey = PartitionKey.defaultKey();
        PartitionState state = this.partitions.get(defaultKey);
        if (state != null) {
            return state;
        }

        ProtoInitializer initializer = this.defaultInitializer;
        if (initializer == null) {
            return null;
        }

        if (this.creationLock) {
            logger.warn("[PARTITION] channel=" + context.getChannel().getChannelId() + " skip creating new partition <default> while partition creation is lock.");
            return null;
        }

        ProtoContextService branch = this.configurePartition(defaultKey, context, initializer);
        if (branch.getChainRoot().isEmpty()) {
            logger.warn("[PARTITION] channel=" + context.getChannel().getChannelId() + " default partition initializer an empty " + kind + " will pass through.");
            return null;
        }

        state = this.startPartition(branch);
        this.partitions.put(defaultKey, state);
        return state;
    }

    private ProtoRcvQueueView<IN> collectBatchMessages(ProtoContext context, ProtoRcvQueue<IN> rcvUp, int downstreamSlotSize, PartitionKey key) {
        int batchLimit = this.partitionRcvSize <= 0 ? 1 : Math.min(rcvUp.queueSize(), this.partitionRcvSize);
        batchLimit = Math.min(batchLimit, Math.max(1, downstreamSlotSize));
        return this.collectMatchedMessages(context, rcvUp, batchLimit, key, STAGE_QUEUE_KEY);
    }

    private ProtoRcvQueueView<IN> collectDroppedMessages(ProtoContext context, ProtoRcvQueue<IN> rcvUp, PartitionKey key) {
        int batchLimit = this.partitionRcvSize <= 0 ? 1 : Math.min(rcvUp.queueSize(), this.partitionRcvSize);
        return this.collectMatchedMessages(context, rcvUp, batchLimit, key, STAGE_QUEUE_KEY);
    }

    private <M> ProtoRcvQueueView<M> collectMatchedMessages(ProtoContext context, ProtoRcvQueue<M> sourceQueue, int batchLimit, PartitionKey expectedKey, String stagingKey) {
        if (batchLimit <= 0) {
            return null;
        }

        int acceptedCount = 0;
        while (acceptedCount < batchLimit && sourceQueue.hasMore()) {
            M item = sourceQueue.peekMessage();
            if (item == null) {
                sourceQueue.skipMessage(1);
                continue;
            }

            PartitionKey itemKey = this.selector.route(context, PartitionDataKind.Message, item);
            if (!ObjectUtils.equals(expectedKey, itemKey)) {
                break;
            }

            sourceQueue.drainToQueue(stagingKey, 1);
            acceptedCount++;
        }

        return acceptedCount <= 0 ? null : sourceQueue.queueView(stagingKey);
    }

    private boolean isDefaultPartitionKey(PartitionKey key) {
        return ObjectUtils.equals(PartitionKey.defaultKey(), key);
    }

    private boolean shouldDropForLockedPartition(PartitionKey key) {
        boolean creatingNamedPartition = this.creationLock && key != null && !this.isDefaultPartitionKey(key);
        return creatingNamedPartition && !this.partitions.containsKey(key) && this.partitionInitializer != null;
    }

    private boolean shouldDropForLockedDefaultPartition(PartitionKey key) {
        boolean checkDefaultPartition = this.creationLock && this.isDefaultPartitionKey(key);
        return checkDefaultPartition && !this.partitions.containsKey(key) && this.defaultInitializer != null;
    }

    private boolean requestClosePartitionState(PartitionKey key) {
        PartitionState state = this.partitions.get(key);
        if (state == null) {
            return false;
        }

        state.requestClose();
        return true;
    }

    private void requestCloseAllPartitionStates() {
        this.closeAllRequested = true;
        for (PartitionState state : this.partitions.values()) {
            state.requestClose();
        }
    }

    private boolean forceClosePartitionState(PartitionKey key) {
        PartitionState removed = this.partitions.remove(key);
        if (removed == null) {
            return false;
        }

        if (ObjectUtils.equals(key, this.pendingPartitionKey)) {
            this.pendingPartitionKey = null;
            this.pendingPartition = false;
        }
        if (ObjectUtils.equals(key, this.pendingSndPartitionKey)) {
            this.pendingSndPartitionKey = null;
            this.pendingSndPartition = false;
        }

        removed.close();
        return true;
    }

    private void forceCloseAllPartitionStates() {
        for (PartitionState state : new ArrayList<>(this.partitions.values())) {
            state.close();
        }

        this.partitions.clear();
        this.pendingPartitionKey = null;
        this.pendingPartition = false;
        this.pendingReceiveRecovery = false;
        this.pendingSndPartitionKey = null;
        this.pendingSndPartition = false;
        this.closeAllRequested = false;
    }

    private void commitRequestedClosures() {
        if (this.partitions.isEmpty()) {
            this.closeAllRequested = false;
            return;
        }

        List<PartitionKey> readyToClose = new ArrayList<>();
        Boolean parentPending = null;
        for (Map.Entry<PartitionKey, PartitionState> entry : this.partitions.entrySet()) {
            PartitionState state = entry.getValue();
            if (this.closeAllRequested) {
                state.requestClose();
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
            readyToClose.add(entry.getKey());
        }

        for (PartitionKey key : readyToClose) {
            this.forceClosePartitionState(key);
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
        private       boolean             receiveRecovery;
        private       int                 activeCalls;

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

            this.activeCalls++;
            try {
                ChainResult cr = this.chainRoot.onRcv(this.context, null, batchMessages == null ? null : batchMessages.toArray(), null);
                this.addPendingSnd(cr.takeData());
                if (cr.getError() != null) {
                    throw cr.getError();
                }

                return cr.getStatus();
            } finally {
                this.activeCalls--;
            }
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

        private ProtoStatus processSend(Object message) throws Throwable {
            this.activeCalls++;
            try {
                ChainResult cr = this.chainRoot.onSnd(this.context, null, message == null ? null : new Object[] { message }, null);
                this.addPendingSnd(cr.takeData());
                if (cr.getError() != null) {
                    throw cr.getError();
                }

                return cr.getStatus();
            } finally {
                this.activeCalls--;
            }
        }

        private ChainResult processInputClosed() throws Throwable {
            this.activeCalls++;
            try {
                ChainResult result = this.chainRoot.endInput(this.context);
                this.addPendingSnd(result.takeData());
                return result;
            } finally {
                this.activeCalls--;
            }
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
            this.activeCalls++;
            try {
                if (isRcv) {
                    return this.chainRoot.onRcvEvent(this.context, null, event);
                } else {
                    return this.chainRoot.onSndEvent(this.context, null, event);
                }
            } finally {
                this.activeCalls--;
            }
        }

        private void requestClose() {
            this.closeRequested = true;
        }

        private boolean isClose() {
            return this.closeRequested;
        }

        private boolean canCommitClose() {
            // A close was requested and the partition is idle.
            return this.closeRequested && this.activeCalls == 0 && this.pendingSnd.isEmpty() &&
                    // Wait for callbacks and both pipeline directions to drain.
                    !this.chainRoot.hasActiveCallbacks(this.context) && !this.chainRoot.hasQueuedReceive() && !this.chainRoot.hasQueuedSend();
        }

        private void close() {
            this.receiveRecovery = false;
            this.chainRoot.onClose(this.context);
            while (!this.pendingSnd.isEmpty()) {
                SoUtils.release(this.pendingSnd.removeFirst());
            }
        }
    }

}
