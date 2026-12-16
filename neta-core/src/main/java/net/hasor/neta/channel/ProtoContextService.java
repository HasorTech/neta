/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.concurrent.timer.Timeout;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBufAllocator;

/**
 * Default {@link ProtoContext} implementation for one logical channel pipeline.
 * <p>It holds the channel-oriented {@link ProtoStackChain}, the typed attachments exposed through
 * {@link ProtoContext#context(Class)}, per-pass flash data, and the reentrant status stack used
 * while nested receive or send operations execute inside the pipeline.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see ProtoContext
 * @see ProtoStackChain
 */
class ProtoContextService implements ProtoBuildContext {
    private static final Object                                 REMOVED_CONTEXT     = new Object();
    private static final ThreadLocal<PipelineCalls>             PIPELINE_CALL_CHAIN = new ThreadLocal<>();
    private final        SoChannel<?>                           channel;
    private final        SoContext                              soContext;
    private final        Map<Class<?>, AtomicReference<Object>> contextData;  // local to this ctx; upward lookup via context(Class<T>)
    private final        ProtoStackChain                        chainRoot;
    private final        Map<String, Object>                    namedHandlerMap;
    private final        ProtoContextService                    parentCtx;
    private final        String                                 parentPrevStackName; // node before Router in parent chain (SND direction); null if Router is head-most
    private final        String                                 parentNextStackName; // node after Router in parent chain (RCV direction); null if Router is tail-most

    private final    Map<String, Object>     flashMap;
    private          InvocationFrame         freeStatus;
    private volatile InvocationFrame         statusCurrent;
    private final    ProtoRecoveryState      recoveryState;
    private          ProtoDuplex<?, ?, ?, ?> recoveryOwner;
    private          String                  recoveryBranchName;
    private          boolean                 closingOutput;
    private          Set<Timeout>            scheduled;

    ProtoContextService(SoChannel<?> channel, SoContext soContext) {
        this.channel = channel;
        this.soContext = soContext;
        this.contextData = new ConcurrentHashMap<>();

        this.parentCtx = null;
        this.parentPrevStackName = null;
        this.parentNextStackName = null;

        this.flashMap = new HashMap<>();
        this.statusCurrent = new InvocationFrame();
        this.recoveryState = new ProtoRecoveryState();

        this.chainRoot = new ProtoStackChain(channel.getConfig(), channel);
        this.namedHandlerMap = new HashMap<>();
    }

    /** Create a branch-mode ProtoContextService with independent contextData. */
    ProtoContextService(ProtoContextService parent, int rcvSlotSize, int sndSlotSize, String parentPrevStackName, String parentNextStackName) {
        this.channel = parent.channel;
        this.soContext = parent.soContext;
        this.contextData = new ConcurrentHashMap<>();  // independent per-ctx; upward lookup is automatic via context(Class<T>)

        this.parentCtx = parent;
        this.parentPrevStackName = parentPrevStackName; // pre-computed at branch creation time, never changes
        this.parentNextStackName = parentNextStackName; // pre-computed at branch creation time, never changes

        this.flashMap = parent.flashMap;
        this.statusCurrent = new InvocationFrame();
        this.recoveryState = parent.recoveryState;

        this.chainRoot = new ProtoStackChain(rcvSlotSize, sndSlotSize, false, channel);
        this.namedHandlerMap = new HashMap<>();
    }

    ProtoStackChain getChainRoot() {
        return this.chainRoot;
    }

    /** Allow the close callbacks and their nested branches to drain output under the channel lock. */
    void runClosingOutput(Runnable action) {
        boolean previous = this.closingOutput;
        this.closingOutput = true;
        try {
            action.run();
        } finally {
            this.closingOutput = previous;
        }
    }

    boolean isClosingOutput() {
        if (this.parentCtx != null) {
            return this.parentCtx.isClosingOutput();
        }
        return this.closingOutput && Thread.holdsLock(this.channel);
    }

    private ProtoContextService rootRecoveryContext() {
        return this.parentCtx != null ? this.parentCtx.rootRecoveryContext() : this;
    }

    // recovery

    void setupRecovery(ProtoDuplex<?, ?, ?, ?> owner, String branchName) {
        this.recoveryOwner = owner;
        this.recoveryBranchName = branchName;
    }

    void registerRecovery(boolean isRcv) {
        // Each enclosing router must be revisited to reach a recovering nested branch.
        for (ProtoContextService current = this; current != null; current = current.parentCtx) {
            this.recoveryState.registerRecovery(isRcv, current.recoveryOwner, current.recoveryBranchName);
        }
    }

    int beginRecovery() {
        return this.recoveryState.beginRecovery();
    }

    void endRecovery() {
        this.recoveryState.endRecovery();
    }

    boolean canDrainRecovery() {
        // Nested callbacks leave pending work for the outer pipeline pass.
        return this.statusCurrent.previous == null && this.recoveryState.hasRecovery();
    }

    boolean hasRecovery(boolean isRcv, ProtoDuplex<?, ?, ?, ?> owner, String branchName) {
        return this.recoveryState.hasRecovery(isRcv, owner, branchName);
    }

    boolean hasRecovery(boolean isRcv, ProtoDuplex<?, ?, ?, ?> owner) {
        return this.recoveryState.hasRecovery(isRcv, owner);
    }

    String activeRecovery(boolean isRcv, ProtoDuplex<?, ?, ?, ?> owner) {
        return this.recoveryState.activeRecovery(isRcv, owner);
    }

    /** Return the registered handler instance by name; return {@code null} if not found. */
    Object getHandler(String name) {
        return this.namedHandlerMap.get(name);
    }

    /** {@inheritDoc} */
    @Override
    public NetConfig getConfig() {
        return this.soContext.getConfig();
    }

    /** {@inheritDoc} */
    @Override
    public SoChannel<?> getChannel() {
        return this.channel;
    }

    /** {@inheritDoc} */
    @Override
    public SoContext getSoContext() {
        return this.soContext;
    }

    /** {@inheritDoc} */
    @Override
    public String getStackName() {
        return this.statusCurrent.stackName;
    }

    void setStackName(String name) {
        this.statusCurrent.stackName = name;
    }

    /** {@inheritDoc} */
    @Override
    public <T> T context(Class<T> attachment) {
        AtomicReference<Object> slot = this.contextData.get(attachment);
        Object stored = slot != null ? slot.get() : null;
        T val = stored != REMOVED_CONTEXT ? (T) stored : null;

        if (val == null && this.parentCtx != null) {
            return this.parentCtx.context(attachment);
        } else {
            return val;
        }
    }

    /** {@inheritDoc} */
    @Override
    public <T> T context(Class<T> attachmentType, T attachment) {
        AtomicReference<Object> slot = this.contextData.get(attachmentType);
        if (attachment == null) {
            if (slot != null) {
                // The marker linearizes removal and prevents writers holding this slot from reviving it.
                slot.getAndSet(REMOVED_CONTEXT);
                this.contextData.remove(attachmentType, slot);
            }
            return null;
        }

        for (; ; ) {
            if (slot == null) {
                AtomicReference<Object> created = new AtomicReference<>(attachment);
                slot = this.contextData.putIfAbsent(attachmentType, created);
                if (slot == null) {
                    return attachment;
                }
            }
            Object previous = slot.get();
            if (previous == REMOVED_CONTEXT) {
                // Help unlink a removed slot before retrying; the conditional remove cannot delete its replacement.
                this.contextData.remove(attachmentType, slot);
                slot = this.contextData.get(attachmentType);
            } else if (slot.compareAndSet(previous, attachment)) {
                // Even an identical value must be published again for callers that mutate attachments.
                return attachment;
            }
        }
    }

    /** {@inheritDoc} */
    @Override
    public <T> T rootContext(Class<T> type) {
        return this.parentCtx != null ? this.parentCtx.rootContext(type) : context(type);
    }

    /** {@inheritDoc} */
    @Override
    public <T> T rootContext(Class<T> type, T value) {
        if (this.parentCtx != null) {
            return this.parentCtx.rootContext(type, value);
        } else {
            return this.context(type, value);
        }
    }

    /** Query callback execution; a null channel means any connection on the current thread. */
    static boolean isInPipeline(NetChannel channel) {
        PipelineCalls calls = PIPELINE_CALL_CHAIN.get();
        if (calls == null || calls.current == null) {
            return false;
        }
        return channel == null || channel.equals(calls.current) || calls.parents != null && calls.parents.contains(channel);
    }

    private void enterPipeline() {
        if (this.channel instanceof NetChannel netChannel) {
            PipelineCalls calls = PIPELINE_CALL_CHAIN.get();
            if (calls == null) {
                calls = new PipelineCalls();
                PIPELINE_CALL_CHAIN.set(calls);
            }
            if (calls.current != null) {
                if (calls.parents == null) {
                    calls.parents = new ArrayDeque<>(4);
                }
                calls.parents.push(calls.current);
            }
            calls.current = netChannel;
        }
    }

    private void exitPipeline() {
        if (this.channel instanceof NetChannel netChannel) {
            PipelineCalls calls = PIPELINE_CALL_CHAIN.get();
            if (calls != null) {
                if (calls.current == netChannel) {
                    calls.current = calls.parents == null ? null : calls.parents.pollFirst();
                } else if (calls.parents != null) {
                    calls.parents.removeFirstOccurrence(netChannel);
                }
            }
        }
    }

    // Ordinary receive and send calls only need the current channel.
    private static final class PipelineCalls {
        private NetChannel        current;
        private Deque<NetChannel> parents;
    }

    /** Enter a new reentrant pipeline frame. */
    private void pushStatus() {
        InvocationFrame next = this.freeStatus;
        if (next == null) {
            next = new InvocationFrame();
        } else {
            this.freeStatus = next.previous;
        }
        next.previous = this.statusCurrent;
        this.statusCurrent = next;
    }

    void clearStatus() {
        this.statusCurrent.clear();
    }

    void clearFlash() {
        this.flashMap.clear();
    }

    // Invocation state is entered and restored together with thread-local callback tracking.

    void beginRcv(Throwable error) {
        if (this.statusCurrent.inRcv || this.statusCurrent.inSnd) {
            this.pushStatus();
        }

        this.statusCurrent.inRcv = true;
        this.statusCurrent.rcvError = error;
        this.enterPipeline();
    }

    boolean beginRcvEvent() {
        // Receive recovery must finish before another input pass.
        boolean recovering = this.recoveryState.isRecoveringReceive();
        boolean checkInput = false;
        if (!recovering) {
            // Draining output can reopen input. Other events must be outside an active receive.
            checkInput = this.statusCurrent.drainingOutput || (!this.isRcv() && (this.isSnd() || !isInPipeline((NetChannel) this.channel) || (this.parentCtx != null && this.parentCtx.statusCurrent.recheckInputAfterEvent)));
        }

        this.beginRcv(null);
        this.statusCurrent.recheckInputAfterEvent = checkInput;
        return checkInput;
    }

    boolean setDrainingOutput(boolean draining) {
        boolean previous = this.statusCurrent.drainingOutput;
        this.statusCurrent.drainingOutput = draining;
        return previous;
    }

    void beginSnd(Throwable error) {
        if (this.statusCurrent.inRcv || this.statusCurrent.inSnd) {
            this.pushStatus();
        }

        this.statusCurrent.inSnd = true;
        this.statusCurrent.sndError = error;
        this.enterPipeline();
    }

    /** Paired with {@code beginRcv}/{@code beginSnd}: pop the current frame, or just clear it when already on the base frame. */
    void end() {
        InvocationFrame finished = this.statusCurrent;
        finished.clear();
        if (finished.previous != null) {
            this.statusCurrent = finished.previous;
            finished.previous = this.freeStatus;
            this.freeStatus = finished;
        }

        this.exitPipeline();
    }

    Throwable getRcvError() {
        return this.statusCurrent.rcvError;
    }

    void setRcvError(Throwable t) {
        this.statusCurrent.rcvError = t;
    }

    Throwable getSndError() {
        return this.statusCurrent.sndError;
    }

    void setSndError(Throwable t) {
        this.statusCurrent.sndError = t;
    }

    /** {@inheritDoc} */
    @Override
    public <T> T flash(String key) {
        return (T) this.flashMap.get(key);
    }

    /** {@inheritDoc} */
    @Override
    public <T> T flash(String key, T flash) {
        if (flash == null) {
            this.flashMap.remove(key);
        } else {
            this.flashMap.put(key, flash);
        }
        return flash;
    }

    /**
     * For branch contexts only. Propagate already encoded data upward through ancestor branches
     * until it reaches the main pipeline. At each level, only handlers between the inner router and
     * that branch's SND-chain head are executed, namely handlers before the owning router in SND
     * direction. The router itself is skipped because the lower branch has already finished encoding.
     */
    private Future<?> sendOrFlushUpward(Object[] encoded) throws Throwable {
        NetChannel netChannel = (NetChannel) this.channel;
        ChainResult result = null;
        if (this.parentPrevStackName != null) {
            result = this.parentCtx.chainRoot.onSnd(this.parentCtx, this.parentPrevStackName, encoded, null);
            encoded = result.takeData();
        } else {
            // No parent encoder runs here to prepend bytes held by an outer recovery round.
            Object[] pending = this.parentCtx.chainRoot.drainHeadSndDown();
            if (pending.length > 0) {
                Object[] ordered = new Object[pending.length + encoded.length];
                System.arraycopy(pending, 0, ordered, 0, pending.length);
                System.arraycopy(encoded, 0, ordered, pending.length, encoded.length);
                encoded = ordered;
            }
        }

        Future<?> sent;
        if (this.parentCtx.parentCtx == null) {
            sent = netChannel.sendEncoded(encoded, true);// parent is the main pipeline.
        } else {
            sent = this.parentCtx.sendOrFlushUpward(encoded);// parent is itself a branch (nested routing).
        }
        return result == null ? sent : result.completeSend(sent);
    }

    /** {@inheritDoc} */
    @Override
    public Future<?> sendData(Object writeData) {
        if (!(this.channel instanceof NetChannel netChannel)) {
            throw new UnsupportedOperationException("only NetChannel support sendData.");
        }

        try {
            synchronized (netChannel) {
                return this.sendDataLocked(netChannel, writeData);
            }
        } finally {
            netChannel.flushPendingIo();
        }
    }

    private Future<?> sendDataLocked(NetChannel netChannel, Object writeData) {
        if (netChannel.rejectsPipelineOutput(true)) {
            return Futures.buildFailed(new SoCloseException("the channel is closed."));
        }
        if (this.parentCtx != null) {
            // in sub pipline, need pop to up parent pipline.
            return this.sendWithinBranch(null, new Object[] { writeData });
        } else {
            // in main pipline, need pop to up parent pipline.
            String current = this.statusCurrent.safeStackName();
            if (this.isRcv() || this.isSnd()) {
                return this.continueCurrentFrame(netChannel, current, new Object[] { writeData });
            } else {
                return netChannel.sendData(writeData, current);
            }
        }
    }

    /** {@inheritDoc} */
    @Override
    public Future<?> sendEncoded(Object encodedData) {
        Objects.requireNonNull(encodedData, "the encoded data is null.");
        return this.sendEncoded(new Object[] { encodedData });
    }

    /** {@inheritDoc} */
    @Override
    public Future<?> sendEncoded(Object[] encodedData) {
        if (!(this.channel instanceof NetChannel netChannel)) {
            throw new UnsupportedOperationException("only NetChannel support sendEncoded.");
        }

        Objects.requireNonNull(encodedData, "the encoded data is null.");

        try {
            synchronized (netChannel) {
                return this.sendEncodedLocked(netChannel, encodedData);
            }
        } finally {
            netChannel.flushPendingIo();
        }
    }

    private Future<?> sendEncodedLocked(NetChannel netChannel, Object[] encodedData) {
        if (netChannel.rejectsPipelineOutput(true)) {
            return netChannel.sendEncoded(encodedData);
        }

        String current = this.statusCurrent.safeStackName();
        String previous = current != null ? this.chainRoot.findPreviousStack(current) : null;

        if (this.parentCtx != null) {
            if (previous != null) {
                try {
                    ChainResult cr = this.chainRoot.onSnd(this, previous, encodedData, null);
                    return cr.completeSend(this.sendOrFlushUpward(cr.takeData()));
                } catch (Throwable e) {
                    return Futures.buildFailed(e);
                }
            }
            try {
                return this.sendOrFlushUpward(encodedData);
            } catch (Throwable e) {
                return Futures.buildFailed(e);
            }
        }

        if (previous != null) {
            try {
                ChainResult cr = this.chainRoot.onSnd(this, previous, encodedData, null);
                return cr.completeSend(netChannel.sendEncoded(cr.takeData(), true));
            } catch (Throwable e) {
                return Futures.buildFailed(e);
            }
        }

        return netChannel.sendEncoded(encodedData, true);
    }

    @Override
    public Timeout schedule(Runnable task, long delay, TimeUnit unit) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(unit, "unit");
        SoContextService service = (SoContextService) this.soContext;
        synchronized (this.channel) {
            if (this.chainRoot.isTerminated()) {
                throw new IllegalStateException("pipeline already closed");
            }
            if (this.scheduled == null) {
                // The timer owns live handles. Do not retain handles cancelled directly by callers.
                this.scheduled = Collections.newSetFromMap(new WeakHashMap<>());
            }

            // Never run application code or wait for the channel lock on the shared timer thread.
            Timeout timeout = service.scheduleTimeout(expired -> {
                SimpleTask callback = new SimpleTask(() -> this.runScheduled(expired, task));
                service.submitSoTask(callback, null).onFailed(f -> Logger.getLogger(ProtoContextService.class).error("Scheduled pipeline task failed", f.getCause()));
            }, delay, unit);
            this.scheduled.add(timeout);
            return timeout;
        }
    }

    private void runScheduled(Timeout timeout, Runnable task) {
        try {
            synchronized (this.channel) {
                if (this.scheduled.remove(timeout) && !this.channel.isClose()) {
                    task.run();
                }
            }
        } finally {
            // A nested send or flush defers transport I/O until the channel lock is released.
            ((NetChannel) this.channel).flushPendingIo();
        }
    }

    void cancelScheduledTasks() {
        if (this.scheduled != null) {
            this.scheduled.forEach(Timeout::cancel);
            this.scheduled.clear();
        }
    }

    /** {@inheritDoc} */
    @Override
    public Future<?> flush() {
        return this.flush(null);
    }

    @Override
    public Future<?> flush(String stackName) {
        if (!(this.channel instanceof NetChannel netChannel)) {
            throw new UnsupportedOperationException("only NetChannel support flush.");
        }

        try {
            synchronized (netChannel) {
                return this.flushLocked(netChannel, stackName);
            }
        } finally {
            netChannel.flushPendingIo();
        }
    }

    private Future<?> flushLocked(NetChannel netChannel, String stackName) {
        if (netChannel.rejectsPipelineOutput(false)) {
            return Futures.buildFailed(new SoCloseException("the channel is closed."));
        }
        if (this.parentCtx != null) {
            // in sub pipline, need pop to up parent pipline.
            return this.sendWithinBranch(stackName, null);
        } else {
            // in main pipline, need pop to up parent pipline.
            String current = stackName != null ? stackName : this.statusCurrent.safeStackName();
            if (this.isRcv() || this.isSnd()) {
                return this.continueCurrentFrame(netChannel, current, null);
            } else {
                return netChannel.flush(current);
            }
        }
    }

    void inputCloseCompleted() {
        synchronized (this.channel) {
            if (this.channel.isClose() || this.chainRoot.isTerminated()) {
                return;
            }
            this.registerRecovery(true);
        }
        this.drainRecoveryIfIdle();
    }

    void scheduleReceiveRecovery() {
        ((SoContextService) this.soContext).submitSoTask(new SimpleTask(this::drainRecoveryIfIdle), null).onFailed(failure -> this.channel.closeNow());
    }

    void drainRecoveryIfIdle() {
        ProtoContextService root = this.rootRecoveryContext();
        NetChannel netChannel = (NetChannel) this.channel;

        try {
            synchronized (netChannel) {
                boolean localPipelineIdle = !netChannel.isClose() && !this.isRcv() && !this.isSnd();
                boolean canRecover = localPipelineIdle && !root.isRcv() && !root.isSnd() && root.canDrainRecovery();
                if (canRecover) {
                    netChannel.resumeRcv();
                }
            }
        } catch (Throwable e) {
            SoException failure = e instanceof SoException ? (SoException) e : new SoRcvException(e.getMessage(), e);
            ((SoContextService) this.soContext).notifyRcvChannelException(netChannel.getChannelId(), false, failure);
        } finally {
            netChannel.flushPendingIo();
        }
    }

    private Future<?> sendWithinBranch(String stackName, Object[] writeData) {
        try {
            ChainResult cr = this.chainRoot.onSnd(this, stackName, writeData, null);
            return cr.completeSend(this.sendOrFlushUpward(cr.takeData()));
        } catch (Throwable e) {
            return Futures.buildFailed(e);
        } finally {
            // A branch may submit encoded output without running the root's recovery loop.
            this.drainRecoveryIfIdle();
        }
    }

    private Future<?> continueCurrentFrame(NetChannel netChannel, String current, Object[] writeData) {
        Objects.requireNonNull(current, "current stackName must not be null while continuing an active message frame.");
        try {
            ChainResult cr = this.chainRoot.onSnd(this, current, writeData, null);
            return cr.completeSend(netChannel.sendEncoded(cr.takeData(), true));
        } catch (Throwable e) {
            return Futures.buildFailed(e);
        }
    }

    /** {@inheritDoc} */
    @Override
    public <T> void fireEvent(Class<T> eventType, T event) throws Throwable {
        this.fireEvent0(eventType, event, this.isRcv());
    }

    /** {@inheritDoc} */
    @Override
    public <T> void fireEventReverse(Class<T> eventType, T event) throws Throwable {
        this.fireEvent0(eventType, event, !this.isRcv());
    }

    /** {@inheritDoc} */
    @Override
    public <T> void fireEventRcv(Class<T> eventType, T event) throws Throwable {
        this.fireEvent0(eventType, event, true);
    }

    /** {@inheritDoc} */
    @Override
    public <T> void fireEventSnd(Class<T> eventType, T event) throws Throwable {
        this.fireEvent0(eventType, event, false);
    }

    private <T> void fireEvent0(Class<T> eventType, T event, boolean rcvDirection) throws Throwable {
        if (!(this.channel instanceof NetChannel netChannel)) {
            throw new UnsupportedOperationException("only NetChannel support fireEvent.");
        }

        try {
            synchronized (netChannel) {
                // Output can publish a change inside a receive frame. A receive replay must not restart itself.
                boolean publishingOutput = this.isSnd() || this.statusCurrent.drainingOutput;
                boolean checkInput = rcvDirection && (!this.isRcv() || publishingOutput) && !this.recoveryState.isRecoveringReceive();
                this.fireEventLocked(eventType, event, rcvDirection);
                boolean canRecheckInput = checkInput && !netChannel.isClose() && !this.chainRoot.isTerminated();
                if (canRecheckInput && (publishingOutput || this.chainRoot.hasPendingReceive())) {
                    this.registerRecovery(true);
                }
            }
        } finally {
            this.drainRecoveryIfIdle();
            netChannel.flushPendingIo();
        }
    }

    private <T> void fireEventLocked(Class<T> eventType, T event, boolean rcvDirection) throws Throwable {
        String current = this.statusCurrent.stackName;
        current = StringUtils.isBlank(current) ? null : current;

        if (event instanceof SoInputCloseEvent && rcvDirection) {
            if (!this.isRcv() || current == null) {
                throw new IllegalStateException("Input completion requires an active receive callback");
            }

            this.chainRoot.finishInput(current);
            return;
        }

        if (this.parentCtx != null) {
            SoEvent soEvent = SoEventObject.of(this.channel, eventType, event);
            // A child pipeline can consume an event before it reaches the root.
            ((NetChannel) this.channel).getMonitor().onEvent(soEvent);
            String found = rcvDirection ?//
                    this.chainRoot.findNextStack(current) ://
                    this.chainRoot.findPreviousStack(current);

            boolean propagate = true;
            if (found != null) {
                if (rcvDirection) {
                    propagate = this.chainRoot.onRcvEvent(this, found, soEvent);
                } else {
                    propagate = this.chainRoot.onSndEvent(this, found, soEvent);
                }
            }
            if (propagate) {
                this.fireEventUpward(rcvDirection, soEvent);
            }
        } else {
            String found = rcvDirection ? this.chainRoot.findNextStack(current) : this.chainRoot.findPreviousStack(current);
            ((NetChannel) this.channel).notifyEvent(rcvDirection, found, eventType, event);
        }
    }

    private void fireEventUpward(boolean isRcv, SoEvent soEvent) throws Throwable {
        boolean propagate = true;
        if (isRcv) {
            // Cross from end of current branch into parent pipeline after the Router
            if (this.parentNextStackName != null) {
                propagate = this.parentCtx.chainRoot.onRcvEvent(this.parentCtx, this.parentNextStackName, soEvent);
            }
        } else {
            // Cross from start of current branch into parent pipeline before the Router
            if (this.parentPrevStackName != null) {
                propagate = this.parentCtx.chainRoot.onSndEvent(this.parentCtx, this.parentPrevStackName, soEvent);
            }
        }

        // If the parent is itself a nested branch, continue crossing upward.
        if (propagate) {
            if (this.parentCtx.parentCtx != null) {
                this.parentCtx.fireEventUpward(isRcv, soEvent);
            } else if (!this.parentCtx.chainRoot.isTerminated()) {
                ((SoContextService) this.soContext).publishEvent(soEvent);
            }
        }
    }

    /** {@inheritDoc} */
    @Override
    public ByteBufAllocator byteBufAllocator() {
        return this.soContext.getByteBufAllocator();
    }

    /** {@inheritDoc} */
    @Override
    public boolean isRcv() {
        return this.statusCurrent.inRcv;
    }

    /** {@inheritDoc} */
    @Override
    public boolean isSnd() {
        return this.statusCurrent.inSnd;
    }

    /** {@inheritDoc} */
    @Override
    public void addFirst(ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        Objects.requireNonNull(encoder, "encoder is null.");
        this.addFirst(handlerName(decoder, encoder), new ProtoDuplexHandlerWrap<>(decoder, encoder));
    }

    /** {@inheritDoc} */
    @Override
    public void addFirst(String name, ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        Objects.requireNonNull(encoder, "encoder is null.");
        this.addFirst(name, new ProtoDuplexHandlerWrap<>(decoder, encoder));
    }

    /** {@inheritDoc} */
    @Override
    public void addFirst(ProtoDuplex<?, ?, ?, ?> duplexer) {
        Objects.requireNonNull(duplexer, "duplexer is null.");
        this.addFirst(handlerName(duplexer), duplexer);
    }

    /** {@inheritDoc} */
    @Override
    public void addFirst(String name, ProtoDuplex<?, ?, ?, ?> duplexer) {
        this.addFirst(name, ProtoConfig.DEFAULT, duplexer);
    }

    /** {@inheritDoc} */
    @Override
    public void addFirst(String name, ProtoConfig protoConf, ProtoDuplex<?, ?, ?, ?> duplexer) {
        Objects.requireNonNull(name, "name is null.");
        Objects.requireNonNull(protoConf, "protoConf is null.");
        Objects.requireNonNull(duplexer, "duplexer is null.");

        if (this.namedHandlerMap.containsKey(name)) {
            throw new UnsupportedOperationException("the duplexer name '" + name + "' already exists.");
        }

        ProtoInvocation<?, ?, ?, ?> invocation = new ProtoInvocation<>(name, protoConf, duplexer, this.chainRoot);
        this.chainRoot.insertProtoStack(invocation);
        this.namedHandlerMap.put(name, duplexer);
    }

    /** {@inheritDoc} */
    @Override
    public void addLast(ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        Objects.requireNonNull(encoder, "encoder is null.");
        this.addLast(handlerName(decoder, encoder), new ProtoDuplexHandlerWrap<>(decoder, encoder));
    }

    /** {@inheritDoc} */
    @Override
    public void addLast(String name, ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        Objects.requireNonNull(encoder, "encoder is null.");
        this.addLast(name, new ProtoDuplexHandlerWrap<>(decoder, encoder));
    }

    /** {@inheritDoc} */
    @Override
    public void addLast(ProtoDuplex<?, ?, ?, ?> duplexer) {
        Objects.requireNonNull(duplexer, "duplexer is null.");
        this.addLast(handlerName(duplexer), duplexer);
    }

    /** {@inheritDoc} */
    @Override
    public void addLast(String name, ProtoDuplex<?, ?, ?, ?> duplexer) {
        this.addLast(name, ProtoConfig.DEFAULT, duplexer);
    }

    /** {@inheritDoc} */
    @Override
    public void addLast(String name, ProtoConfig protoConf, ProtoDuplex<?, ?, ?, ?> duplexer) {
        Objects.requireNonNull(name, "name is null.");
        Objects.requireNonNull(protoConf, "protoConf is null.");
        Objects.requireNonNull(duplexer, "duplexer is null.");

        if (this.namedHandlerMap.containsKey(name)) {
            throw new UnsupportedOperationException("the duplexer name '" + name + "' already exists.");
        }

        ProtoInvocation<?, ?, ?, ?> invocation = new ProtoInvocation<>(name, protoConf, duplexer, this.chainRoot);
        this.chainRoot.appendProtoStack(invocation);
        this.namedHandlerMap.put(name, duplexer);
    }

    /** {@inheritDoc} */
    @Override
    public void addLast(String name, ProtoConfig protoConf, ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        Objects.requireNonNull(encoder, "encoder is null.");
        this.addLast(name, protoConf, new ProtoDuplexHandlerWrap<>(decoder, encoder));
    }

    /** {@inheritDoc} */
    @Override
    public void addFirst(String name, ProtoConfig protoConf, ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        Objects.requireNonNull(encoder, "encoder is null.");
        this.addFirst(name, protoConf, new ProtoDuplexHandlerWrap<>(decoder, encoder));
    }

    /** {@inheritDoc} */
    @Override
    public void addFirstEncoder(ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(encoder, "encoder is null.");
        this.addFirstEncoder(handlerName(encoder), encoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addFirstEncoder(String name, ProtoHandler<?, ?> encoder) {
        this.addFirstEncoder(name, ProtoConfig.DEFAULT, encoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addFirstEncoder(String name, ProtoConfig protoConf, ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(name, "name is null.");
        Objects.requireNonNull(protoConf, "protoConf is null.");
        Objects.requireNonNull(encoder, "encoder is null.");

        if (this.namedHandlerMap.containsKey(name)) {
            throw new UnsupportedOperationException("the encoder or duplexer name '" + name + "' already exists.");
        }

        ProtoEncoderDuplexWrap<Object, ?, ?> duplexer = new ProtoEncoderDuplexWrap<>(encoder);
        ProtoInvocation<?, ?, ?, ?> invocation = new ProtoInvocation<>(name, protoConf, duplexer, this.chainRoot);
        this.chainRoot.insertProtoStack(invocation);
        this.namedHandlerMap.put(name, encoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addLastEncoder(ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(encoder, "encoder is null.");
        this.addLastEncoder(handlerName(encoder), encoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addLastEncoder(String name, ProtoHandler<?, ?> encoder) {
        this.addLastEncoder(name, ProtoConfig.DEFAULT, encoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addLastEncoder(String name, ProtoConfig protoConf, ProtoHandler<?, ?> encoder) {
        Objects.requireNonNull(name, "name is null.");
        Objects.requireNonNull(protoConf, "protoConf is null.");
        Objects.requireNonNull(encoder, "encoder is null.");

        if (this.namedHandlerMap.containsKey(name)) {
            throw new UnsupportedOperationException("the encoder or duplexer name '" + name + "' already exists.");
        }

        ProtoEncoderDuplexWrap<Object, ?, ?> duplexer = new ProtoEncoderDuplexWrap<>(encoder);
        ProtoInvocation<?, ?, ?, ?> invocation = new ProtoInvocation<>(name, protoConf, duplexer, this.chainRoot);
        this.chainRoot.appendProtoStack(invocation);
        this.namedHandlerMap.put(name, encoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addFirstDecoder(ProtoHandler<?, ?> decoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        this.addFirstDecoder(handlerName(decoder), decoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addFirstDecoder(String name, ProtoHandler<?, ?> decoder) {
        this.addFirstDecoder(name, ProtoConfig.DEFAULT, decoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addFirstDecoder(String name, ProtoConfig protoConf, ProtoHandler<?, ?> decoder) {
        Objects.requireNonNull(name, "name is null.");
        Objects.requireNonNull(protoConf, "protoConf is null.");
        Objects.requireNonNull(decoder, "decoder is null.");

        if (this.namedHandlerMap.containsKey(name)) {
            throw new UnsupportedOperationException("the decoder or duplexer name '" + name + "' already exists.");
        }

        ProtoDecoderDuplexWrap<?, ?, Object> duplexer = new ProtoDecoderDuplexWrap<>(decoder);
        ProtoInvocation<?, ?, ?, ?> invocation = new ProtoInvocation<>(name, protoConf, duplexer, this.chainRoot);
        this.chainRoot.insertProtoStack(invocation);
        this.namedHandlerMap.put(name, decoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addLastDecoder(ProtoHandler<?, ?> decoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        this.addLastDecoder(handlerName(decoder), decoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addLastDecoder(String name, ProtoHandler<?, ?> decoder) {
        this.addLastDecoder(name, ProtoConfig.DEFAULT, decoder);
    }

    /** {@inheritDoc} */
    @Override
    public void addLastDecoder(String name, ProtoConfig protoConf, ProtoHandler<?, ?> decoder) {
        Objects.requireNonNull(name, "name is null.");
        Objects.requireNonNull(protoConf, "protoConf is null.");
        Objects.requireNonNull(decoder, "decoder is null.");

        if (this.namedHandlerMap.containsKey(name)) {
            throw new UnsupportedOperationException("the decoder or duplexer name '" + name + "' already exists.");
        }

        ProtoDecoderDuplexWrap<?, ?, Object> duplexer = new ProtoDecoderDuplexWrap<>(decoder);
        ProtoInvocation<?, ?, ?, ?> invocation = new ProtoInvocation<>(name, protoConf, duplexer, this.chainRoot);
        this.chainRoot.appendProtoStack(invocation);
        this.namedHandlerMap.put(name, decoder);
    }

    private static String handlerName(Object handler) {
        return Integer.toHexString(System.identityHashCode(handler));
    }

    private static String handlerName(ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        return handlerName(decoder) + "/" + handlerName(encoder);
    }

    private static final class InvocationFrame {
        private boolean         inRcv;
        private boolean         inSnd;
        private boolean         drainingOutput;
        private boolean         recheckInputAfterEvent;
        private String          stackName;
        private Throwable       rcvError;
        private Throwable       sndError;
        // Each frame belongs to either the active call stack or the free list.
        private InvocationFrame previous;

        private void clear() {
            this.inRcv = false;
            this.inSnd = false;
            this.drainingOutput = false;
            this.recheckInputAfterEvent = false;
            this.stackName = null;
            this.rcvError = null;
            this.sndError = null;
        }

        private String safeStackName() {
            return StringUtils.isBlank(this.stackName) ? null : this.stackName;
        }
    }
}
