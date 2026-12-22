/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Single node in the doubly linked handler chain of {@link ProtoStackChain}.
 * <p>It wraps one {@link ProtoDuplex} together with its RCV_UP and SND_UP queues and implements
 * bidirectional event propagation through links to previous and next nodes.</p>
 * <pre>
 *              Protocol Layer(0)               Protocol Layer(1)
 *         ┏━━━━━━━━━━━━━━━━━━━━━━━━┓       ┏━━━━━━━━━━━━━━━━━━━━━━━━┓
 *         ┃             ╭┄┄┄┄┄┄┄┄┄┄┸┄┄┄┄┄┄┄┸┄┄┄┄┄┄┄┄┄┄╮             ┃
 * DATA -> ┃ RCV_UP      ┆ RCV_DOWN    <=>    RCV_UP   ┆    RCV_DOWN ┃  -> ...
 *         ┃             ┆                             ┆             ┃
 * ...  <- ┃ SND_DOWN    ┆ SND_UP      <=>    SND_DOWN ┆      SND_UP ┃  <- DATA
 *         ┃             ╰┄┄┄┄┄┄┄┄┄┄┰┄┄┄┄┄┄┄┰┄┄┄┄┄┄┄┄┄┄╯             ┃
 *         ┗━━━━━━━━━━━━━━━━━━━━━━━━┛       ┗━━━━━━━━━━━━━━━━━━━━━━━━┛
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-20
 */
class ProtoInvocation<RCV_UP, RCV_DOWN, SND_UP, SND_DOWN> {
    public static final  String                                          RCV_ERROR_TAG = ProtoStackChain.class.getName() + "-rcv-error-tag";
    public static final  String                                          SND_ERROR_TAG = ProtoStackChain.class.getName() + "-snd-error-tag";
    private static final Logger                                          logger        = Logger.getLogger(ProtoInvocation.class);
    private final        ProtoQueueView                                  rcvUp;
    private final        ProtoQueueView                                  sndUp;
    private final        SendInput                                       sendInput;
    private final        String                                          name;
    private final        ProtoDuplex<RCV_UP, RCV_DOWN, SND_UP, SND_DOWN> handler;
    private final        ProtoStackChain                                 chainRoot;
    private              SoInputCloseEvent                               inputClose;
    private              boolean                                         inputFinishRequested;
    private              boolean                                         inputEnded;
    private              boolean                                         receiveWaitingForSend;
    private              Throwable                                       inputError;
    protected            ProtoInvocation<Object, Object, Object, Object> previous;
    protected            ProtoInvocation<Object, Object, Object, Object> next;

    ProtoInvocation(String name, ProtoConfig config, ProtoDuplex<RCV_UP, RCV_DOWN, SND_UP, SND_DOWN> handler, ProtoStackChain chainRoot) {
        Objects.requireNonNull(handler, "handler is null.");

        this.name = name;
        this.handler = handler;
        this.chainRoot = chainRoot;

        this.rcvUp = new ProtoQueueView(config.rcvSlotSize(chainRoot.defaultRcvSlots()));
        this.sendInput = new SendInput(config.sndSlotSize(chainRoot.defaultSndSlots()));
        this.sndUp = new ProtoQueueView(this.sendInput);
    }

    void bindReceiveRecovery(ProtoContextService context, boolean upstream) {
        this.rcvUp.bindSlotRecovery(context, upstream);
        // A handler can hold a send view past the traversal and consume it later.
        this.sndUp.bindSlotRecovery(context, false);
    }

    /**
     * Bind an on-writable-recovered callback for this node's outbound upstream queue.
     * @param callback callback triggered when the queue recovers from full to writable
     */
    public void bindSndUpWritable(Runnable callback) {
        this.sndUp.onRecoveredWritable(callback);
    }

    /**
     * Offer a batch of data into this node's inbound upstream queue.
     * @param offerData data array to offer
     * @return whether the whole batch was accepted successfully
     */
    public boolean offerRcvUp(Object[] offerData) {
        return this.rcvUp.offerMessage(offerData);
    }

    /**
     * Offer a batch of data into this node's outbound upstream queue.
     * @param offerData data array to offer
     * @return whether the whole batch was accepted successfully
     */
    public boolean offerSndUp(Object[] offerData) {
        return this.sndUp.offerMessage(offerData);
    }

    /**
     * Return the current remaining slot count of the inbound upstream queue.
     * @return remaining writable slot count
     */
    public int rcvUpSlotSize() {
        return this.rcvUp.slotSize();
    }

    /**
     * Return the current remaining slot count of the outbound upstream queue.
     * @return remaining writable slot count
     */
    public int sndUpSlotSize() {
        return this.sndUp.slotSize();
    }

    SendInput sendInput() {
        return this.sendInput;
    }

    /** Return the name of the current {@link ProtoDuplex}. */
    public String getName() {
        return this.name;
    }

    boolean isInputEnded() {
        return this.inputEnded;
    }

    /** A receive-side lifecycle signal; finalization waits until the current callback returns. */
    void finishInput() {
        this.inputFinishRequested = true;
        this.chainRoot.markInputEnding();

        CompletableFuture<Void> pending = this.inputClose != null ? this.inputClose.completion() : null;
        if (pending != null) {
            pending.complete(null);
        }
    }

    boolean hasQueuedReceiveInput() {
        return this.rcvUp.slotSize() < this.rcvUp.getCapacity();
    }

    boolean hasActiveCallbacks() {
        if (this.handler instanceof ProtoRoutingDuplex<?, ?> routing) {
            return routing.hasActiveCallbacks();
        }
        if (this.handler instanceof ProtoPartitionDuplex<?, ?> partitions) {
            return partitions.hasActiveCallbacks();
        }

        return false;
    }

    boolean hasQueuedReceive() {
        if (this.hasQueuedReceiveInput()) {
            return true;
        }

        if (this.handler instanceof ProtoRoutingDuplex<?, ?> routing) {
            return routing.hasQueuedReceive();
        }
        if (this.handler instanceof ProtoPartitionDuplex<?, ?> partitions) {
            return partitions.hasQueuedReceive();
        }

        return false;
    }

    boolean hasQueuedSend() {
        // Queue views still own their source slots even when the main queue is empty.
        if (this.sndUp.slotSize() < this.sndUp.getCapacity()) {
            return true;
        }

        if (this.handler instanceof ProtoRoutingDuplex<?, ?> routing) {
            return routing.hasQueuedSend();
        }
        if (this.handler instanceof ProtoPartitionDuplex<?, ?> partitions) {
            return partitions.hasQueuedSend();
        }

        return false;
    }

    /**
     * Return the compact monitor string for the current node.
     * @return string containing the name and queue-capacity information
     */
    @Override
    public String toString() {
        return "Handler [name=" + this.name + ", queue=" + this.rcvUp.queueSize() + ", slot=" + this.sndUp.slotSize() + "]";
    }

    /** Return RCV queue occupancy as {@code "current/capacity"}; for unbounded queues, return {@code "n/500+"}. */
    public String toMonitorRcvString() {
        int capacity = this.rcvUp.getCapacity();
        if (capacity > 500) {
            return this.rcvUp.queueSize() + "/500+";
        } else {
            return this.rcvUp.queueSize() + "/" + capacity;
        }
    }

    /** Return SND queue occupancy as {@code "current/capacity"}; for unbounded queues, return {@code "n/500+"}. */
    public String toMonitorSndString() {
        int capacity = this.sndUp.getCapacity();
        if (capacity > 500) {
            return this.sndUp.queueSize() + "/500+";
        } else {
            return this.sndUp.queueSize() + "/" + capacity;
        }
    }

    /** Set {@code stackName} in the context, then invoke {@link ProtoDuplex#onInit} on the wrapped handler. */
    public void onInit(ProtoContext protoCtx) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        try {
            ctx.setStackName(this.name);
            this.handler.onInit(this.name, this.rcvUp.getCapacity(), this.sndUp.getCapacity(), protoCtx);
        } catch (Throwable e) {
            long channelID = protoCtx.getChannel().getChannelId();
            if (protoCtx.getConfig().isPrintLog()) {
                logger.error("channel(" + channelID + ") Stack " + this.name + " onInit error: " + e.getMessage(), e);
            } else {
                logger.error("channel(" + channelID + ") Stack " + this.name + " onInit error: " + e.getMessage());
            }
            throw e;
        } finally {
            ctx.setStackName(null);
        }
    }

    /** Set {@code stackName} in the context, then invoke {@link ProtoDuplex#onActive} on the wrapped handler. */
    public void onActive(ProtoContext protoCtx) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        try {
            ctx.setStackName(this.name);
            this.handler.onActive(protoCtx);
        } catch (Throwable e) {
            long channelID = protoCtx.getChannel().getChannelId();
            if (protoCtx.getConfig().isPrintLog()) {
                logger.error("channel(" + channelID + ") Stack " + this.name + " onActive error: " + e.getMessage(), e);
            } else {
                logger.error("channel(" + channelID + ") Stack " + this.name + " onActive error: " + e.getMessage());
            }
            throw e;
        } finally {
            ctx.setStackName(null);
        }
    }

    /** Set {@code stackName} in the context, then invoke {@link ProtoDuplex#onClose} on the wrapped handler. */
    public void onClose(ProtoContext protoCtx) {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        try {
            ctx.setStackName(this.name);
            this.handler.onClose(protoCtx);
        } catch (Throwable e) {
            long channelID = protoCtx.getChannel().getChannelId();
            if (protoCtx.getConfig().isPrintLog()) {
                logger.error("channel(" + channelID + ") Stack " + this.name + " onClose error: " + e.getClass().getName() + ": " + e.getMessage(), e);
            } else {
                logger.error("channel(" + channelID + ") Stack " + this.name + " onClose error: " + e.getMessage());
            }
        } finally {
            ctx.setStackName(null);
        }
    }

    /**
     * Perform final queue cleanup after {@link #onClose(ProtoContext)} returns.
     * <p>This method releases messages still left in the current handler node and still owned by
     * its queues. It is separated from {@code onClose} so handler close logic runs first, and queue
     * leftovers are reclaimed unconditionally afterward in the protocol-stack close path.</p>
     */
    public void afterClose() {
        this.rcvUp.clearAndClose();
        this.sndUp.clearAndClose();

        CompletableFuture<Void> pending = this.inputClose != null ? this.inputClose.completion() : null;
        if (pending != null && !pending.isDone()) {
            pending.completeExceptionally(new SoCloseException("Protocol node closed before input finalization: " + this.name));
        }
    }

    /** Deliver a network event to the wrapped handler. Return {@code true} to continue propagation, or {@code false} to consume the event. */
    public boolean onEvent(ProtoContext protoCtx, SoEvent event, boolean isRcv) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        try {
            ctx.setStackName(this.name);
            return this.handler.onEvent(protoCtx, event, isRcv);
        } catch (Throwable e) {
            long channelID = protoCtx.getChannel().getChannelId();
            if (protoCtx.getConfig().isPrintLog()) {
                logger.error("channel(" + channelID + ") " + (isRcv ? "rcv " : "snd ") + this.name + " onEvent error: " + e.getMessage(), e);
            } else {
                logger.error("channel(" + channelID + ") " + (isRcv ? "rcv " : "snd ") + this.name + " onEvent error: " + e.getMessage());
            }
            throw e;
        } finally {
            ctx.setStackName(null);
        }
    }

    /** Execute one processing pass for the current handler node. */
    public ProtoStatus doLayer(ProtoContext protoCtx, boolean isRcv) throws Throwable {
        ProtoContextService ctx = (ProtoContextService) protoCtx;
        // A decoder's outbound adapter only forwards queued messages and propagates errors.
        if (!isRcv && this.handler.getClass() == ProtoDecoderDuplexWrap.class && !this.sndUp.hasMore()) {
            return ProtoStatus.Next;
        }

        ProtoRcvQueue<RCV_UP> rcvUp = (ProtoRcvQueue<RCV_UP>) this.rcvUp;
        ProtoSndQueue<RCV_DOWN> rcvDown = (ProtoSndQueue<RCV_DOWN>) (this.next == null ? this.chainRoot.getTailRcvDown() : this.next.rcvUp);
        ProtoRcvQueue<SND_UP> sndUp = (ProtoRcvQueue<SND_UP>) this.sndUp;
        ProtoSndQueue<SND_DOWN> sndDown = (ProtoSndQueue<SND_DOWN>) (this.previous == null ? this.chainRoot.getHeadSndDown() : this.previous.sndUp);
        boolean closing = isRcv && (this.previous == null ? this.chainRoot.isInputClosed() : this.previous.inputEnded);

        try {
            ctx.setStackName(this.name);
            // An outbound slot can also unblock receive work such as a TLS handshake.
            if (!isRcv && this.receiveWaitingForSend && sndDown.hasSlot()) {
                this.receiveWaitingForSend = false;
                ctx.registerRecovery(true);
            }

            Throwable ctxError = isRcv ? ctx.getRcvError() : ctx.getSndError();
            if (ctxError == null) {
                try {
                    if (isRcv && this.inputError != null) {
                        if (((ProtoRcvQueue<?>) rcvDown).hasMore()) {
                            return ProtoStatus.Next;
                        }
                        throw this.inputError;
                    }

                    if (isRcv && this.inputEnded) {
                        if (rcvUp.hasMore()) {
                            throw new SoInputCloseException("Data received after end of stream: " + this.name);
                        }
                        return ProtoStatus.Next;
                    }

                    if (closing && this.inputClose == null) {
                        SoChannel<?> channel = ctx.getChannel();
                        SoInputCloseEvent inputEvent = channel instanceof NetChannel ? ((NetChannel) channel).inputCloseEvent() : SoInputCloseEvent.INSTANCE;
                        this.inputClose = new SoInputCloseEvent(inputEvent.isLocal());
                        SoEvent event = SoEventObject.of(channel, SoInputCloseEvent.class, this.inputClose);
                        // Each node owns its notification; consuming it does not acknowledge EOF.
                        this.handler.onEvent(protoCtx, event, true);
                        CompletableFuture<Void> pending = this.inputClose.completion();
                        if (pending != null) {
                            pending.whenComplete((result, failure) -> ctx.inputCloseCompleted());
                        }
                        if (this.chainRoot.isTerminated()) {
                            return ProtoStatus.Abort;
                        }
                    }
                    CompletableFuture<Void> pending = isRcv && this.inputClose != null ? this.inputClose.completion() : null;
                    boolean finalized = checkInputFinalization(pending);
                    ProtoStatus status = this.handler.onMessage(protoCtx, isRcv, rcvUp, rcvDown, sndUp, sndDown);
                    if (isRcv && !(this.handler instanceof ProtoDecoderDuplexWrap)) {
                        this.receiveWaitingForSend = !sndDown.hasSlot();
                    }
                    // Asynchronous completion may fail while the handler produces its final data.
                    if (!finalized) {
                        finalized = checkInputFinalization(pending);
                    }
                    boolean explicitlyFinished = this.inputFinishRequested || finalized;
                    boolean finishingInput = isRcv && (explicitlyFinished || (closing && pending == null));
                    if (finishingInput && (status == ProtoStatus.Next || status == ProtoStatus.Stop)) {
                        if (!rcvUp.hasMore()) {
                            this.inputEnded = true;
                            this.chainRoot.markInputEnding();
                            if (status == ProtoStatus.Stop) {
                                ctx.registerRecovery(true);
                            }
                        } else if (explicitlyFinished || rcvDown.hasSlot()) {
                            throw new SoInputCloseException("Unconsumed input at end of stream: " + this.name);
                        }
                    }
                    if (isRcv && (closing || this.inputFinishRequested) && status == ProtoStatus.Abort) {
                        this.chainRoot.markInputFailed();
                    }
                    return status;
                } catch (Throwable e) {
                    if (this.chainRoot.isTerminated()) {
                        // Reentrant close already cleaned the handler; do not enter onError again.
                        throw e;
                    }

                    if (isRcv && (closing || this.inputFinishRequested)) {
                        if (this.inputError == null && ((ProtoRcvQueue<?>) rcvDown).hasMore()) {
                            // Final valid messages must reach downstream before a later EOF error.
                            this.inputError = e;
                            ctx.registerRecovery(true);
                            return ProtoStatus.Next;
                        }
                        this.chainRoot.markInputFailed();
                    }

                    String msgTag = isRcv ? "rcv" : "snd";
                    long channelID = protoCtx.getChannel().getChannelId();
                    if (protoCtx.getConfig().isPrintLog()) {
                        logger.error(msgTag + "(" + channelID + ") " + this.handler.getClass() + " an error has occurred " + e.getClass().getName() + ": " + e.getMessage(), e);
                    } else {
                        logger.error(msgTag + "(" + channelID + ") " + this.handler.getClass() + " an error has occurred " + e.getClass().getName() + ": " + e.getMessage());
                    }

                    if (isRcv) {
                        ctx.setRcvError(e);
                    } else {
                        ctx.setSndError(e);
                    }

                    ctxError = e;
                }
            }

            return this.handler.onError(protoCtx, isRcv, ctxError, this.createExceptionHandler(isRcv, ctx));
        } finally {
            ctx.setStackName(null);
        }
    }

    private ProtoExceptionHolder createExceptionHandler(boolean isRcv, ProtoContextService ctx) {
        return new ProtoExceptionHolderImpl(isRcv, ctx);
    }

    /** Observe one fully published completion result, preserving the original failure. */
    private static boolean checkInputFinalization(CompletableFuture<Void> completion) throws Throwable {
        if (completion == null || !completion.isDone()) {
            return false;
        }

        try {
            completion.join();
        } catch (CompletionException failure) {
            throw failure.getCause() != null ? failure.getCause() : failure;
        }
        return true;
    }

    private record ProtoExceptionHolderImpl(boolean isRcv, ProtoContextService context) implements ProtoExceptionHolder {

        @Override
        public void clear() {
            if (this.isRcv) {
                this.context.setRcvError(null);
            } else {
                this.context.setSndError(null);
            }
        }

        @Override
        public String toString() {
            return "ProtoExceptionHolderImpl[isRcv=" + this.isRcv + ", context=" + this.context + "]";
        }
    }
}
