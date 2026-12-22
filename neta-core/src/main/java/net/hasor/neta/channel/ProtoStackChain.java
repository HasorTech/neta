/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;

/**
 * Root object of the bidirectional handler chain.
 * <p>It manages the doubly linked list composed of {@link ProtoInvocation} nodes. RCV events
 * propagate head to tail, while SND events propagate tail to head.</p>
 * <pre>
 *   head → [Inv-0] → [Inv-1] → ... → [Inv-N] → tailRcvDown   (RCV)
 *   headSndDown ← [Inv-0] ← [Inv-1] ← ... ← [Inv-N] ← tail   (SND)
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-20
 */
class ProtoStackChain {
    private static final Logger                      logger = Logger.getLogger(ProtoStackChain.class);
    private static final ByteBuf[]                   EMPTY  = new ByteBuf[0];
    private final        Object                      pipeLock;
    private final        ProtoQueue<Object>          tailRcvDown;
    private              Runnable                    tailRcvDownWritable;
    private final        SendInput                   headSndDown;
    private              Runnable                    headSndDownWritable;
    private final        boolean                     rootPipeline;
    private              ProtoInvocation<?, ?, ?, ?> head;
    private              ProtoInvocation<?, ?, ?, ?> tail;
    private              long                        channelID;
    private              boolean                     inputClosed;
    private              boolean                     inputEnding;
    private              boolean                     inputFailed;
    private              boolean                     terminated;
    private              Deque<ChainResult>          heldOutput;

    ProtoStackChain(SoConfig protoConf, Object pipeLock) {
        this(protoConf.getRcvSlotSize(), protoConf.getSndSlotSize(), true, pipeLock);
    }

    ProtoStackChain(int rcvSlotSize, int sndSlotSize, boolean rootPipeline, Object pipeLock) {
        this.pipeLock = pipeLock;
        this.tailRcvDown = new ProtoQueue<>(rcvSlotSize < 0 ? -1 : rcvSlotSize);
        this.headSndDown = new SendInput(sndSlotSize);
        this.rootPipeline = rootPipeline;
    }

    /** Return the tail RCV-down queue, the decoded output of the last handler in the RCV chain. */
    public ProtoQueue<?> getTailRcvDown() {
        return this.tailRcvDown;
    }

    /** Return the head SND-down queue, the encoded output that the SND chain pushes toward the network. */
    public ProtoQueue<?> getHeadSndDown() {
        return this.headSndDown;
    }

    // Partition capacities belong to their output queues, not to the parent channel.
    int defaultRcvSlots() {
        return this.rootPipeline ? this.tailRcvDown.getCapacity() : -1;
    }

    int defaultSndSlots() {
        return this.rootPipeline ? this.headSndDown.getCapacity() : -1;
    }

    boolean isEmpty() {
        return this.head == null;
    }

    boolean isInputClosed() {
        return this.inputClosed;
    }

    boolean isTerminated() {
        return this.terminated;
    }

    boolean hasActiveCallbacks(ProtoContext context) {
        synchronized (this.pipeLock) {
            if (context.isRcv() || context.isSnd()) {
                return true;
            }

            for (ProtoInvocation<?, ?, ?, ?> current = this.head; current != null; current = current.next) {
                if (current.hasActiveCallbacks()) {
                    return true;
                }
            }

            return false;
        }
    }

    boolean hasQueuedReceive() {
        synchronized (this.pipeLock) {
            if (this.tailRcvDown.slotSize() < this.tailRcvDown.getCapacity()) {
                return true;
            }

            for (ProtoInvocation<?, ?, ?, ?> current = this.head; current != null; current = current.next) {
                if (current.hasQueuedReceive()) {
                    return true;
                }
            }

            return false;
        }
    }

    boolean hasPendingReceive() {
        return (this.inputEnding && !this.isInputComplete()) || this.hasQueuedReceive();
    }

    boolean hasQueuedReceiveBefore(String stackName) {
        synchronized (this.pipeLock) {
            for (ProtoInvocation<?, ?, ?, ?> current = this.head; current != null; current = current.next) {
                // Include this node's input, but do not recurse back into its partitions.
                if (StringUtils.equals(current.getName(), stackName)) {
                    return current.hasQueuedReceiveInput();
                }
                if (current.hasQueuedReceive()) {
                    return true;
                }
            }
            return false;
        }
    }

    boolean hasQueuedSend() {
        synchronized (this.pipeLock) {
            if (this.headSndDown.slotSize() < this.headSndDown.getCapacity()) {
                return true;
            }

            if (this.heldOutput != null) {
                for (ChainResult output : this.heldOutput) {
                    if (output.dataSize() > 0) {
                        return true;
                    }
                }
            }
            for (ProtoInvocation<?, ?, ?, ?> current = this.head; current != null; current = current.next) {
                if (current.hasQueuedSend()) {
                    return true;
                }
            }

            return false;
        }
    }

    boolean isInputEnding() {
        return this.inputEnding;
    }

    /** Complete the receive producer named by an active context's lifecycle event. */
    void finishInput(String stackName) {
        for (ProtoInvocation<?, ?, ?, ?> node = this.head; node != null; node = node.next) {
            if (StringUtils.equals(node.getName(), stackName)) {
                node.finishInput();
                return;
            }
        }
        throw new IllegalStateException("Input-close source not found: " + stackName);
    }

    void markInputEnding() {
        this.inputEnding = true;
    }

    boolean isInputFailed() {
        return this.inputFailed;
    }

    void markInputFailed() {
        this.inputFailed = true;
    }

    boolean isInputComplete() {
        synchronized (this.pipeLock) {
            return this.inputFailed || (this.tail == null ? this.inputClosed : this.tail.isInputEnded()) && !this.tailRcvDown.hasMore();
        }
    }

    ChainResult endInput(ProtoContext protoCtx) throws Throwable {
        synchronized (this.pipeLock) {
            this.inputClosed = true;
            this.inputEnding = true;
            return this.onRcvInternal(protoCtx, null, null, null, false);
        }
    }

    /**
     * Append {@code invocation} to the tail of the handler chain.
     * <pre>  head → … → [existing tail] → [invocation]  (RCV direction)</pre>
     */
    public void appendProtoStack(ProtoInvocation<?, ?, ?, ?> invocation) {
        if (this.head == null) {
            this.head = this.tail = invocation;
        } else {
            invocation.previous = (ProtoInvocation<Object, Object, Object, Object>) this.tail;
            this.tail.next = (ProtoInvocation<Object, Object, Object, Object>) invocation;
            this.tail = invocation;
        }
    }

    /**
     * Insert {@code invocation} at the head of the handler chain.
     * <pre>  [invocation] → [existing head] → … → tail  (RCV direction)</pre>
     */
    public void insertProtoStack(ProtoInvocation<?, ?, ?, ?> invocation) {
        if (this.head == null) {
            this.head = this.tail = invocation;
        } else {
            this.head.previous = (ProtoInvocation<Object, Object, Object, Object>) invocation;
            invocation.next = (ProtoInvocation<Object, Object, Object, Object>) this.head;
            this.head = invocation;
        }
    }

    /**
     * Return the current remaining slot count of the root send-down queue.
     * @return remaining writable slot count of the send queue
     */
    public int getSndSlotSize() {
        return this.headSndDown.slotSize();
    }

    // A bare channel has no codec. Its output queue is also the application entrance.
    SendInput sendInput(String name) {
        if (this.tail == null) {
            return this.headSndDown;
        }
        for (ProtoInvocation<?, ?, ?, ?> node = this.tail; node != null; node = node.previous) {
            if (name == null || StringUtils.equals(name, node.getName())) {
                return node.sendInput();
            }
        }
        throw new IllegalArgumentException("Unknown send entry: " + name);
    }

    // Preserve submission order across named entrances, flushes and raw writes.
    SendInput.Batch takeSend(long sequence, boolean publish) {
        for (ProtoInvocation<?, ?, ?, ?> node = this.tail; node != null; node = node.previous) {
            SendInput.Batch batch = node.sendInput().take(sequence, publish);
            if (batch != null) {
                return batch;
            }
        }
        return this.headSndDown.take(sequence, false);
    }

    int rcvUpSlotSize() {
        return this.head == null ? Integer.MAX_VALUE : this.head.rcvUpSlotSize();
    }

    /** Return the name of the handler immediately following {@code withName} in the RCV chain. */
    public String findNextStack(String withName) {
        ProtoInvocation<?, ?, ?, ?> current = this.head;
        while (current != null) {
            if (StringUtils.equals(current.getName(), withName)) {
                if (current.next != null) {
                    return current.next.getName();
                } else {
                    return null; // has no next
                }
            } else {
                current = current.next;
            }
        }

        return null;
    }

    /** Return the name of the handler immediately preceding {@code withName} in the RCV chain. */
    public String findPreviousStack(String withName) {
        ProtoInvocation<?, ?, ?, ?> current = this.tail;
        while (current != null) {
            if (StringUtils.equals(current.getName(), withName)) {
                if (current.previous != null) {
                    return current.previous.getName();
                } else {
                    return null; // has no previous
                }
            } else {
                current = current.previous;
            }
        }

        return null;
    }

    /**
     * Trigger the initialization lifecycle of the whole handler chain and bind recovery callbacks.
     * @param protoCtx current protocol context
     * @throws Throwable thrown when initialization of any handler fails
     */
    public void onInit(ProtoContext protoCtx) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        try {
            this.channelID = protoCtx.getChannel().getChannelId();

            ProtoInvocation<?, ?, ?, ?> current = this.head;
            while (current != null && !this.terminated) {
                current.onInit(protoCtx);
                if (this.terminated) {
                    break;
                }

                current.bindReceiveRecovery(ctx, current.previous != null || !this.rootPipeline);
                if (current.next != null) {
                    current.bindSndUpWritable(() -> ctx.registerRecovery(false));
                }

                current = current.next;
            }

            if (!this.terminated && this.tail != null) {
                this.tailRcvDownWritable = () -> ctx.registerRecovery(true);
            }
            if (!this.terminated && this.head != null) {
                this.headSndDownWritable = () -> ctx.registerRecovery(false);
            }
        } finally {
            this.clearTerminatedQueues();
            if (this.rootPipeline) {
                ctx.clearStatus();
                ctx.clearFlash();
            }
        }
    }

    /**
     * Trigger the activation lifecycle of the whole handler chain.
     * @param protoCtx current protocol context
     * @throws Throwable thrown when activation of any handler fails
     */
    public void onActive(ProtoContext protoCtx) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        try {
            ProtoInvocation<?, ?, ?, ?> current = this.head;
            while (current != null && !this.terminated) {
                current.onActive(protoCtx);
                current = current.next;
            }
        } finally {
            this.clearTerminatedQueues();
            if (this.rootPipeline) {
                ctx.clearStatus();
                ctx.clearFlash();
            }
        }
    }

    /**
     * Trigger the close lifecycle of the whole handler chain and release leftover queue data afterward.
     * @param protoCtx current protocol context
     */
    public void onClose(ProtoContext protoCtx) {
        synchronized (this.pipeLock) {
            this.closeInternal(protoCtx);
        }
    }

    private void closeInternal(ProtoContext protoCtx) {
        if (this.terminated) {
            return;
        }

        // Graceful draining precedes this lifecycle; close admission alone is not terminal.
        this.terminated = true;
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        ctx.cancelScheduledTasks();
        try {
            ProtoInvocation<?, ?, ?, ?> current = this.head;
            while (current != null) {
                current.onClose(protoCtx);// No exceptions will be thrown.
                current = current.next;
            }
        } finally {
            // Handlers close first, then each stage releases any queue-owned residue.
            this.clearTerminatedQueues();
            if (this.heldOutput != null) {
                for (ChainResult held : this.heldOutput) {
                    for (Object data : held.takeData()) {
                        SoUtils.release(data);
                    }
                }
            }

            this.tailRcvDownWritable = null;
            this.headSndDownWritable = null;
            if (this.rootPipeline) {
                ctx.clearStatus();
                ctx.clearFlash();
            }
        }
    }

    private void clearTerminatedQueues() {
        if (!this.terminated) {
            return;
        }

        // A callback that initiated close can still append output before it unwinds.
        for (ProtoInvocation<?, ?, ?, ?> current = this.head; current != null; current = current.next) {
            current.afterClose();
        }

        this.tailRcvDown.clearAndRelease();
        this.headSndDown.clearAndRelease();
    }

    private void offerMessage(boolean isRcv, ProtoInvocation<?, ?, ?, ?> invocation, Object[] offerData) throws ProtoFullException {
        if (offerData == null) {
            return;
        }

        boolean accepted;
        int slotSize;
        if (isRcv) {
            accepted = invocation.offerRcvUp(offerData);
            slotSize = invocation.rcvUpSlotSize();
        } else {
            accepted = invocation.offerSndUp(offerData);
            slotSize = invocation.sndUpSlotSize();
        }

        if (!accepted) {
            // Rejected transport input has no queue owner; send rejection remains caller-owned.
            if (isRcv) {
                for (Object input : offerData)
                    SoUtils.release(input);
            }
            String msgTag = isRcv ? "rcv" : "snd";
            int require = offerData.length;

            String msg = String.format("%s(%s) ProtoStackChain slot is full, available slot is %s, require %s.", msgTag, this.channelID, slotSize, require);
            logger.error(msg);
            throw new ProtoFullException(msg);
        }
    }

    private void printLog(boolean isRcv, String msg) {
        if (isRcv) {
            logger.info("rcv(" + this.channelID + ") " + msg);
        } else {
            logger.info("snd(" + this.channelID + ") " + msg);
        }
    }

    /** Drain all pending data in {@code headSndDown} into an array. */
    Object[] drainHeadSndDown() {
        int queueSize = this.headSndDown.queueSize();
        int heldSize = 0;
        if (this.heldOutput != null) {
            for (ChainResult held : this.heldOutput) {
                heldSize = Math.addExact(heldSize, held.dataSize());
            }
        }
        if (queueSize == 0 && heldSize == 0) {
            return EMPTY;
        }

        boolean wasFull = this.headSndDown.wasFull();
        Object[] result;
        if (heldSize == 0) {
            result = this.headSndDown.takeMessageToArray(queueSize);
        } else {
            result = new Object[Math.addExact(heldSize, queueSize)];
            int offset = 0;
            for (ChainResult held : this.heldOutput) {
                Object[] previous = held.takeData();
                System.arraycopy(previous, 0, result, offset, previous.length);
                offset += previous.length;
            }
            while (this.headSndDown.hasMore()) {
                result[offset++] = this.headSndDown.takeMessage();
            }
        }

        if (wasFull) {
            this.fireSndRecover();
        }

        return result;
    }

    /** Drain all pending data in {@code tailRcvDown} into an array. */
    private Object[] drainTailRcvDown() {
        int queueSize = this.tailRcvDown.queueSize();
        if (queueSize == 0) {
            return EMPTY;
        }

        boolean wasFull = this.tailRcvDown.wasFull();
        Object[] result = this.tailRcvDown.takeMessageToArray(queueSize);

        if (wasFull) {
            this.fireRcvRecover();
        }

        return result;
    }

    // ------------------------------------------------------------
    // Recovery
    // ------------------------------------------------------------

    /**
     * Register one writable-recovered notification in the receive direction.
     */
    public void fireRcvRecover() {
        if (this.tailRcvDown.slotSize() <= 0 || this.tailRcvDownWritable == null) {
            return;
        }

        this.tailRcvDownWritable.run();
    }

    /**
     * Register one writable-recovered notification in the send direction.
     */
    private void fireSndRecover() {
        if (this.headSndDown.slotSize() <= 0 || this.headSndDownWritable == null) {
            return;
        }

        this.headSndDownWritable.run();
    }

    private ChainResult holdOutput(ChainResult result) {
        if (result.dataSize() == 0) {
            return null;
        }

        if (this.heldOutput == null) {
            this.heldOutput = new ArrayDeque<>();
        }
        this.heldOutput.addLast(result);
        return result;
    }

    private void releaseHeldOutput(ChainResult held) {
        if (held != null) {
            this.heldOutput.removeLast();
        }
    }

    private ChainResult drainRecover(ProtoContextService ctx, ChainResult baseResult, boolean wireOutput) throws Throwable {
        boolean receiving = ctx.isRcv();
        ChainResult currentResult = baseResult;
        // An unhandled failure has already traversed this pass; leave recovery to a later invocation.
        while (!this.terminated && currentResult.getError() == null && ctx.getSndError() == null && ctx.canDrainRecovery()) {
            int recoveryMask = ctx.beginRecovery();
            try {
                if ((recoveryMask & ProtoRecoveryState.RECOVERY_RCV) != 0 && !this.inputFailed) {
                    ChainResult held = wireOutput ? this.holdOutput(currentResult) : null;
                    ctx.beginRcv(null);
                    try {
                        currentResult = this.mergeResult(currentResult, this.onRcvLife(ctx, null, null), receiving);
                    } finally {
                        ctx.end();
                        this.releaseHeldOutput(held);
                    }
                }

                if (!this.terminated && ctx.getSndError() == null && (recoveryMask & ProtoRecoveryState.RECOVERY_SND) != 0) {
                    ChainResult held = wireOutput ? this.holdOutput(currentResult) : null;
                    try {
                        ProtoStatus lastStatus = this.drainSend(ctx, null, null);
                        currentResult = this.mergeResult(currentResult, new ChainResult(this.drainHeadSndDown(), lastStatus, ctx.getSndError()), !receiving);
                    } finally {
                        this.releaseHeldOutput(held);
                    }
                }
            } finally {
                ctx.endRecovery();
            }
        }
        if (this.terminated) {
            for (Object data : currentResult.takeData()) {
                SoUtils.release(data);
            }
            return ChainResult.EMPTY;
        }

        return currentResult;
    }

    private ChainResult mergeResult(ChainResult current, ChainResult extra, boolean sameDirection) {
        if (extra == null) {
            return current;
        }
        if (current == null) {
            return extra;
        }

        // Recovery can produce wire data in either direction. An inbound Abort must not
        // cancel an outbound close frame, and a later pass cannot undo an earlier Abort.
        ProtoStatus status = sameDirection && current.getStatus() != ProtoStatus.Abort ? extra.getStatus() : current.getStatus();
        Throwable error = extra.getError() != null ? extra.getError() : current.getError();
        Object[] currentData = current.takeData();
        Object[] extraData = extra.takeData();
        if (ArrayUtils.isEmpty(extraData)) {
            return new ChainResult(currentData, status, error);
        }
        if (ArrayUtils.isEmpty(currentData)) {
            return new ChainResult(extraData, status, error);
        }

        Object[] mergeData = new Object[currentData.length + extraData.length];
        System.arraycopy(currentData, 0, mergeData, 0, currentData.length);
        System.arraycopy(extraData, 0, mergeData, currentData.length, extraData.length);
        return new ChainResult(mergeData, status, error);
    }

    // ------------------------------------------------------------
    // RCV
    // ------------------------------------------------------------

    /**
     * Execute one receive-direction pipeline run starting from the specified node.
     * @param protoCtx current protocol context
     * @param stackName start handler name; when {@code null}, start from the chain head
     * @param rcvData input data
     * @param rcvError initial receive error
     * @return chain result produced by this run
     * @throws Throwable thrown when pipeline execution fails
     */
    public ChainResult onRcv(ProtoContext protoCtx, String stackName, Object[] rcvData, Throwable rcvError) throws Throwable {
        return this.onRcvInternal(protoCtx, stackName, rcvData, rcvError, false);
    }

    /**
     * Run the RCV chain and return the produced output directly, bypassing the {@code PlayLoad}
     * subscription dispatch. The returned data combines the received output (tail RCV-down queue)
     * and any SND-up response (head SND-down queue) produced while processing the input.
     * @param protoCtx current protocol context
     * @param stackName start handler name; when {@code null}, start from the chain head
     * @param rcvData input data
     * @param rcvError initial receive error
     * @return chain result produced by this run
     * @throws Throwable thrown when pipeline execution fails
     */
    public ChainResult onRcvDirect(ProtoContext protoCtx, String stackName, Object[] rcvData, Throwable rcvError) throws Throwable {
        return this.onRcvInternal(protoCtx, stackName, rcvData, rcvError, true);
    }

    private ChainResult onRcvInternal(ProtoContext protoCtx, String stackName, Object[] rcvData, Throwable rcvError, boolean direct) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        synchronized (this.pipeLock) {
            if (this.terminated) {
                if (rcvData != null) {
                    for (Object input : rcvData) {
                        SoUtils.release(input);
                    }
                }
                return ChainResult.EMPTY;
            }

            ctx.beginRcv(rcvError);
            try {
                ChainResult result;
                if (this.head == null) {
                    result = direct ? ChainResult.EMPTY : this.triggerRcvWithEmpty(ctx, rcvData);
                } else {
                    result = this.onRcvLife(ctx, stackName, rcvData, direct);
                }

                if (!this.rootPipeline || !ctx.canDrainRecovery()) {
                    return result;
                } else {
                    // Direct receive results also contain decoded objects, not just transport bytes.
                    return this.drainRecover(ctx, result, !direct);
                }
            } finally {
                this.clearTerminatedQueues();
                ctx.end();
                if (this.rootPipeline) {
                    ctx.clearFlash();
                }
            }
        }
    }

    private ChainResult triggerRcvWithEmpty(ProtoContextService ctx, Object[] sndData) {
        if (!this.rootPipeline) {
            return ChainResult.EMPTY;
        }

        // 1st onReceive
        if (sndData != null) {
            for (Object obj : sndData) {
                if (this.terminated) {
                    SoUtils.release(obj);
                    continue;
                }

                PlayLoad playLoad = PlayLoadObject.of(ctx.getChannel(), obj, true, false);
                ((SoContextService) ctx.getSoContext()).trigger(playLoad);
            }
        }

        // 2st onError
        Throwable ctxError = ctx.getRcvError();
        if (!this.terminated && ctxError != null) {
            PlayLoad playLoad = PlayLoadObject.ofError(ctx.getChannel(), ctxError, true, false);
            ((SoContextService) ctx.getSoContext()).trigger(playLoad);
        }
        return ChainResult.EMPTY;
    }

    private ChainResult onRcvLife(ProtoContextService ctx, String stackName, Object[] rcvData) throws Throwable {
        return this.onRcvLife(ctx, stackName, rcvData, false);
    }

    private ChainResult onRcvLife(ProtoContextService ctx, String stackName, Object[] rcvData, boolean direct) throws Throwable {
        boolean found = false;
        ProtoStatus lastStatus = ProtoStatus.Next;
        ProtoInvocation<?, ?, ?, ?> current = this.head;
        Deque<ProtoInvocation<?, ?, ?, ?>> receiveOutput = null;

        while (current != null && !this.terminated) {
            try {
                if (!found) {
                    if (stackName == null || StringUtils.equals(current.getName(), stackName)) {
                        found = true;
                        this.offerMessage(true, current, rcvData);
                    } else {
                        continue;
                    }
                }

                ProtoInvocation<?, ?, ?, ?> receiver = current.previous;
                int sendSlots = receiver == null ? 0 : receiver.sndUpSlotSize();
                ProtoStatus status;
                while (true) {
                    status = current.doLayer(ctx, true);
                    if (this.terminated) {
                        return ChainResult.EMPTY;
                    }

                    if (status == ProtoStatus.Retry) {
                        if (ctx.getConfig().isPrintLog()) {
                            this.printLog(true, "Stack " + current.getName() + " doRetry");
                        }
                        continue;
                    } else if (status == ProtoStatus.Next || status == ProtoStatus.Stop || status == ProtoStatus.Abort) {
                        break;
                    } else {
                        throw new UnsupportedOperationException("unsupported status = " + status);
                    }
                }

                if (receiver != null && receiver.sndUpSlotSize() < sendSlots) {
                    if (receiveOutput == null) {
                        receiveOutput = new ArrayDeque<>();
                    }
                    receiveOutput.addFirst(receiver);
                }

                if (status == ProtoStatus.Next && current.next == null) {
                    this.drainSend(ctx, stackName, receiveOutput);
                } else if (status == ProtoStatus.Stop && (this.head != this.tail || !this.rootPipeline)) {
                    this.drainSend(ctx, current.getName(), receiveOutput);
                }

                lastStatus = status;
                if (status == ProtoStatus.Stop || status == ProtoStatus.Abort) {
                    break;
                }
            } finally {
                current = current.next;
            }
        }

        // Drain headSndDown once — all snd output from both rcv and snd pipeline execution ends up here.
        ChainResult result = ChainResult.EMPTY;
        try {
            if (lastStatus == ProtoStatus.Stop) {
                ctx.setRcvError(null);
            }
            Throwable residualError = ctx.getRcvError();
            Object[] data = drainHeadSndDown();
            if (data.length == 0 && lastStatus == ProtoStatus.Next && residualError == null) {
                result = ChainResult.EMPTY;
            } else {
                result = new ChainResult(data, lastStatus, residualError);
            }
        } finally {
            if (direct) {
                // Direct mode: collect the received output instead of dispatching it to subscribers.
                Object[] received = drainTailRcvDown();
                if (received.length > 0) {
                    result = mergeResult(result, new ChainResult(received, ProtoStatus.Next, null), false);
                }
            } else {
                ChainResult held = this.holdOutput(result);
                try {
                    this.triggerRcv(ctx);
                } finally {
                    this.releaseHeldOutput(held);
                }
            }
        }
        return result;
    }

    private void triggerRcv(ProtoContextService ctx) {
        if (!this.rootPipeline || this.terminated) {
            return; // in branch mode, data stays in tailRcvDown for the routing node to collect
        }

        // 1st onReceive
        if (this.tailRcvDown.hasMore()) {
            while (!this.terminated && this.tailRcvDown.hasMore()) {
                boolean wasFull = this.tailRcvDown.wasFull();
                PlayLoad playLoad = PlayLoadObject.of(ctx.getChannel(), this.tailRcvDown.takeMessage(), true, false);

                if (wasFull) {
                    this.fireRcvRecover();
                }

                ((SoContextService) ctx.getSoContext()).trigger(playLoad);
            }
        }

        // 2st onError
        Throwable ctxError = ctx.getRcvError();
        if (!this.terminated && ctxError != null) {
            PlayLoad playLoad = PlayLoadObject.ofError(ctx.getChannel(), ctxError, true, false);
            ((SoContextService) ctx.getSoContext()).trigger(playLoad);
        }
    }

    // ------------------------------------------------------------
    // SND
    // ------------------------------------------------------------

    /**
     * Execute one send-direction pipeline run starting from the specified node.
     * @param protoCtx current protocol context
     * @param stackName start handler name; when {@code null}, start from the chain tail
     * @param sndData input data
     * @param sndError initial send error
     * @return chain result produced by this run
     * @throws Throwable thrown when pipeline execution fails
     */
    public ChainResult onSnd(ProtoContext protoCtx, String stackName, Object[] sndData, Throwable sndError) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        synchronized (this.pipeLock) {
            if (this.terminated) {
                if (ArrayUtils.isNotEmpty(sndData)) {
                    throw new SoCloseException("the protocol chain is closed.");
                }
                return ChainResult.EMPTY;
            }

            ctx.beginSnd(sndError);
            try {
                ChainResult result;
                if (this.tail == null) {
                    if (sndError != null) {
                        this.triggerSend(ctx);
                    }
                    result = new ChainResult(sndData, ProtoStatus.Next, sndError);
                } else {
                    ProtoStatus lastStatus = this.doSndLife(ctx, stackName, sndData, null);
                    Throwable residualError = ctx.getSndError();
                    Object[] data = drainHeadSndDown();
                    result = new ChainResult(data, lastStatus, residualError);
                }

                if (!this.rootPipeline || !ctx.canDrainRecovery()) {
                    return result;
                } else {
                    return this.drainRecover(ctx, result, true);
                }
            } finally {
                this.clearTerminatedQueues();
                ctx.end();
                if (this.rootPipeline && !ctx.isRcv()) {
                    ctx.clearFlash();
                }
            }
        }
    }

    private ProtoStatus drainSend(ProtoContextService ctx, String stackName, Deque<ProtoInvocation<?, ?, ?, ?>> receiveOutput) throws Throwable {
        boolean previous = ctx.setDrainingOutput(true);
        try {
            ProtoStatus status = this.doSndLife(ctx, stackName, null, receiveOutput);
            // A stopped send pass can leave independent output queued by receive callbacks.
            while (status == ProtoStatus.Stop && receiveOutput != null && !receiveOutput.isEmpty() && !this.terminated) {
                ProtoInvocation<?, ?, ?, ?> target = receiveOutput.removeFirst();
                status = this.doSndLife(ctx, target.getName(), null, receiveOutput);
            }
            return status;
        } finally {
            ctx.setDrainingOutput(previous);
        }
    }

    private ProtoStatus doSndLife(ProtoContextService ctx, String stackName, Object[] sndData, Deque<ProtoInvocation<?, ?, ?, ?>> receiveOutput) throws Throwable {
        boolean found = false;
        ProtoStatus lastStatus = ProtoStatus.Next;
        ProtoInvocation<?, ?, ?, ?> current = this.tail;

        while (current != null && !this.terminated) {
            try {
                if (receiveOutput != null && receiveOutput.peekFirst() == current) {
                    receiveOutput.removeFirst();
                }

                if (!found) {
                    if (stackName == null || StringUtils.equals(current.getName(), stackName)) {
                        found = true;
                        this.offerMessage(false, current, sndData);
                    } else {
                        continue;
                    }
                }

                ProtoStatus status;
                while (true) {
                    status = current.doLayer(ctx, false);
                    if (this.terminated) {
                        this.clearTerminatedQueues();
                        return ProtoStatus.Abort;
                    }

                    if (status == ProtoStatus.Retry) {
                        if (ctx.getConfig().isPrintLog()) {
                            this.printLog(false, "Stack " + current.getName() + " doRetry");
                        }
                        continue;
                    } else if (status == ProtoStatus.Next) {
                        break;
                    } else if (status == ProtoStatus.Stop) {
                        break;
                    } else if (status == ProtoStatus.Abort) {
                        break;
                    } else {
                        throw new UnsupportedOperationException("unsupported status = " + status);
                    }
                }

                lastStatus = status;
                if (status == ProtoStatus.Stop || status == ProtoStatus.Abort) {
                    ctx.setSndError(null);
                    break;
                }
            } finally {
                current = current.previous;
            }
        }

        this.triggerSend(ctx);
        return lastStatus;
    }

    private void triggerSend(ProtoContextService ctx) {
        if (!this.rootPipeline || this.terminated) {
            return; // in branch mode, errors are handled by the routing node
        }

        Throwable ctxError = ctx.getSndError();
        if (ctxError != null) {
            PlayLoad playLoad = PlayLoadObject.ofError(ctx.getChannel(), ctxError, false, true);
            ((SoContextService) ctx.getSoContext()).trigger(playLoad);
        }
    }

    // ------------------------------------------------------------
    // Event
    // ------------------------------------------------------------

    /**
     * Propagate a network event in receive direction starting from the specified node.
     * @param protoCtx current protocol context
     * @param stackName start handler name; when {@code null}, start from the chain head
     * @param event network event to propagate
     * @return {@code true} when the event was not consumed on this chain and may keep propagating
     * @throws Throwable thrown when event handling fails
     */
    public boolean onRcvEvent(ProtoContext protoCtx, String stackName, SoEvent event) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        synchronized (this.pipeLock) {
            if (this.terminated) {
                return false;
            }

            boolean checkInput = ctx.beginRcvEvent();
            try {
                boolean continueStatus = true;
                boolean found = false;
                ProtoInvocation<?, ?, ?, ?> current = this.head;

                while (current != null && !this.terminated) {
                    try {
                        if (!found) {
                            if (stackName == null || StringUtils.equals(current.getName(), stackName)) {
                                found = true;
                            } else {
                                continue;
                            }
                        }

                        if (continueStatus) {
                            continueStatus = current.onEvent(protoCtx, event, true);
                        }
                    } finally {
                        current = current.next;
                    }
                }

                boolean targetStillActive = !this.terminated && found;
                if (targetStillActive) {
                    // A completed handshake can unblock plaintext even without new network input.
                    boolean inputReady = checkInput && this.hasPendingReceive();
                    if (inputReady || event.getData() instanceof SslHandshakeEvent handshake && handshake.isComplete()) {
                        ctx.registerRecovery(true);
                    }
                }
                return !this.terminated && continueStatus;
            } finally {
                this.clearTerminatedQueues();
                ctx.end();
                if (this.rootPipeline) {
                    ctx.clearFlash();
                }
            }
        }
    }

    /**
     * Propagate a network event in send direction starting from the specified node.
     * @param protoCtx current protocol context
     * @param stackName start handler name; when {@code null}, start from the chain tail
     * @param event network event to propagate
     * @return {@code true} when the event was not consumed on this chain and may keep propagating
     * @throws Throwable thrown when event handling fails
     */
    public boolean onSndEvent(ProtoContext protoCtx, String stackName, SoEvent event) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        synchronized (this.pipeLock) {
            if (this.terminated) {
                return false;
            }

            ctx.beginSnd(null);
            try {
                boolean continueStatus = true;
                boolean found = false;
                ProtoInvocation<?, ?, ?, ?> current = this.tail;

                while (current != null && !this.terminated) {
                    try {
                        if (!found) {
                            if (stackName == null || StringUtils.equals(current.getName(), stackName)) {
                                found = true;
                            } else {
                                continue;
                            }
                        }

                        if (continueStatus) {
                            continueStatus = current.onEvent(protoCtx, event, false);
                        }
                    } finally {
                        current = current.previous;
                    }
                }

                return !this.terminated && continueStatus;
            } finally {
                this.clearTerminatedQueues();
                ctx.end();
                if (this.rootPipeline && !ctx.isRcv()) {
                    ctx.clearFlash();
                }
            }
        }
    }

    // ------------------------------------------------------------
    // Statistical
    // ------------------------------------------------------------

    /**
     * Render the handler chain as a bordered table that shows the name of each layer and the
     * current RCV/SND queue occupancy, {@code current/capacity}.
     * <pre>
     * ┏━ name ━━━━━━━━ rcv ↓  snd ━┓
     * ┃ handlerA  [↑ 0/8,  ↓ 0/8 ] ┃
     * ┃ handlerB  [↑ 0/8,  ↓ 0/8 ] ┃
     * ┗━ name ━ ↑  rcv  ━━━ snd ━━━┛
     * </pre>
     */
    @Override
    public String toString() {
        List<String> layerNames = new ArrayList<>();
        List<String> monitorRcv = new ArrayList<>();
        List<String> monitorSnd = new ArrayList<>();
        String rootRcv = rootMonitorRcvString() + " (RCV)";
        String rootSnd = rootMonitorSndString() + " (SND)";

        // nameLength
        int maxNameLength = 0;
        int rcvMaxLength = rootRcv.length() + 1;
        int sndMaxLength = rootSnd.length();

        ProtoInvocation<?, ?, ?, ?> layer = this.head;
        int layerCount = 0;

        while (layer != null) {
            String layerName = layer.getName();
            layerName = StringUtils.isBlank(layerName) ? ("Layer@" + Integer.toHexString(layer.hashCode())) : layerName;
            layerNames.add(layerName);
            maxNameLength = Math.max(maxNameLength, layerName.length());

            monitorRcv.add(layer.toMonitorRcvString() + ",");
            monitorSnd.add(layer.toMonitorSndString());
            layerCount++;

            layer = layer.next;
        }

        // bodyLength
        for (int i = 0; i < layerCount; i++) {
            rcvMaxLength = Math.max(rcvMaxLength, monitorRcv.get(i).length());
            sndMaxLength = Math.max(sndMaxLength, monitorSnd.get(i).length());
        }

        // build string
        StringBuilder sb = new StringBuilder();
        String nameBorder = StringUtils.repeat("━", maxNameLength);
        String rcvBorder = StringUtils.repeat("━", rcvMaxLength);
        String sndBorder = StringUtils.repeat("━", sndMaxLength);

        sb.append(String.format("┏━%s━━━━%s ↓ %s ━┓\n", nameBorder, rcvBorder, rootSnd));
        for (int i = 0; i < layerCount; i++) {
            String layerName = StringUtils.rightPad(layerNames.get(i), maxNameLength, " ");
            String rcvPart = StringUtils.rightPad(monitorRcv.get(i), rcvMaxLength, " ");
            String sndPart = StringUtils.rightPad(monitorSnd.get(i), sndMaxLength, " ");
            sb.append(String.format("┃ %s [↑ %s ↓ %s] ┃\n", layerName, rcvPart, sndPart));
        }
        sb.append(String.format("┗━%s━ ↑ %s ━━━%s━━┛", nameBorder, rootRcv, sndBorder));

        return sb.toString();
    }

    private String rootMonitorRcvString() {
        int capacity = this.tailRcvDown.getCapacity();
        if (capacity > 500) {
            return this.tailRcvDown.queueSize() + "/500+";
        } else {
            return this.tailRcvDown.queueSize() + "/" + capacity;
        }
    }

    private String rootMonitorSndString() {
        int capacity = this.headSndDown.getCapacity();
        if (capacity > 500) {
            return this.headSndDown.queueSize() + "/500+";
        } else {
            return this.headSndDown.queueSize() + "/" + capacity;
        }
    }
}
