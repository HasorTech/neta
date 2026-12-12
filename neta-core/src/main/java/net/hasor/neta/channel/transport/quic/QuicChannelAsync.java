/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.QuicPendingControls.PendingControl;
import net.hasor.neta.channel.transport.quic.QuicPings.PendingPing;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.QuicStreamFrame;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicDataFrames;
import net.hasor.neta.channel.transport.quic.handshake.QuicPostHandshakeCrypto;
import net.hasor.neta.channel.transport.quic.parameter.QuicLocalTransportParameters;
import net.hasor.neta.channel.transport.quic.stream.QuicStreamIds;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;

/**
 * Core implementation of a QUIC connection built on top of UDP.
 * <p><b>The internal subsystem layout is as follows:</b>
 * <pre>
 *   inbound UDP packet
 *        |
 *        +--> packet decrypt / parse
 *        +--> ACK tracker
 *        +--> sent-packet tracker + congestion control
 *        +--> flow control
 *        +--> stream reassembly / stream dispatch
 *        +--> datagram dispatch
 *   outbound frame
 *        |
 *        +--> ACK coalescing
 *        +--> short-header packet build
 *        +--> sent-packet tracking
 *        +--> UDP send
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicChannelAsync implements AsyncChannel {
    private static final Logger                          logger            = Logger.getLogger(QuicChannelAsync.class);
    private final        long                            channelId;
    private final        SocketAddress                   localAddress;
    private final        boolean                         clientMode;
    private final        QuicSoConfig                    quicSoConfig;
    //
    private final        DatagramChannel                 ownerUdp;
    private final        QuicListen                      forListen;
    private final        ProtoInitializer                initializer;
    private volatile     ProtoInitializer                streamInitializer;
    private final        SoContextService                context;
    private final        QuicAsyncChannelHandshake       handshake;
    //
    private final        AtomicBoolean                   closed;
    //
    private final        Set<Long>                       streamIds;
    private final        Map<Long, QuicStreamChannel>    streamMap;
    private final        Map<Long, QuicStreamState>      streamStates;
    private final        QuicRetiredStreams              retiredStreams    = new QuicRetiredStreams();
    //
    // ── ACK, Loss Detection, Congestion Control, Flow Control
    private final        QuicAckTracker                  ackTracker;
    private final        QuicSentPacketTracker           sentPacketTracker;
    private final        QuicCongestionControl           congestionControl;
    private final        QuicFlowControl                 flowControl;
    //
    // ── Stream Reassembly
    private final        QuicDatagramEndpoint            datagrams;
    // Guarded by streamMap; the initializer itself always runs outside that monitor.
    private final        Map<Long, StreamCreation>       streamCreations   = new HashMap<>();
    //
    private final        QuicPostHandshakeCrypto         postHandshakeCrypto;
    //
    // ── Connection ID Management
    private final        QuicConnectionIdManager         cidManager;
    //
    // ── Path Validation
    private              Future<?>                       terminalExpiry;
    private final        QuicPaths                       paths;
    private              byte[]                          currentAddressTokenFrame;
    private final        QuicStreamInput                 streamInput       = new QuicStreamInput(this);
    private final        QuicClientMigration             clientMigration;
    private final        QuicApplicationFrames           frames;
    private volatile     QuicPeerPath                    previousPathProbe;
    private final        QuicPings                       pings             = new QuicPings(this);
    private final        AtomicBoolean                   messageWriting;
    private final        QuicApplicationPacketSender     packetSender;
    private final        QuicPathMtuDiscovery            pathMtu;
    /** Last connection send or receive, in milliseconds. */
    private volatile     long                            lastActivityTime;
    private final        Map<Long, QuicMessageWriteTask> messageWriters    = new HashMap<>();
    private final        QuicSendPriority                sendPriority      = new QuicSendPriority();
    static final         int                             FLOW_BLOCKED      = -2;
    final                QuicLocalTransportParameters    localParameters;
    private final        QuicStreamLimits                streamLimits;
    private final        QuicConnectionCredit            credit;
    private final        QuicBlockedWriters              blockedWriters;
    private final        QuicStreamIds                   streamNumbers;
    private              QuicChannel                     quicChannel;
    private final        QuicApplicationRecovery         recovery;
    static final         long                            MAX_STREAM_COUNT  = 1L << 60;
    static final         long                            MAX_STREAM_ID     = (1L << 62) - 1;
    private static final int                             MAX_PENDING_PINGS = 256;
    private final        QuicPendingControls             pendingControls   = new QuicPendingControls();
    private final        QuicIdleTimer                   idleTimer;
    private              IdleTask                        idleTask;

    private final QuicClientEarlyOutput earlyOutput = new QuicClientEarlyOutput(this);

    /** Reserve the stream before application code can allocate another local stream in its initializer. */
    void reserveEarlyStream() throws Throwable {
        QuicEarlyData write = this.handshake.earlyWrite;
        if (write == null) {
            return;
        }
        if (this.handshake.rejectedEarlyFlight()) {
            this.sentPacketTracker.discardRejectedEarlyPackets();
        }
        if (write.mode == QuicEarlyData.Mode.DATAGRAM || !this.handshake.isSslEnabled()) {
            return;
        }
        long limit = this.streamLimits.peerCount(write.mode == QuicEarlyData.Mode.BIDIRECTIONAL);
        if (limit == 0) {
            return;
        }
        QuicStreamState stream = registerStreamState(write.streamId(), true);
        boolean pending = !this.handshake.earlyWriteCompleted();
        this.earlyOutput.reserve(stream, pending);
        int sent = this.handshake.acceptedEarlyBytes();
        stream.addSendOffset(sent);
        this.credit.sent(sent);
        stream.finSent = !pending && write.fin;
        if (sent > 0 || !pending) {
            this.streamNumbers.recordLocalOpen(write.streamId());
        }
    }

    void publishEarlyWrite() {
        this.earlyOutput.publish(this.quicChannel);
    }

    public QuicChannelAsync(QuicInitConfigData handshakeData, DatagramChannel ownerUdp, QuicSoConfig soConfig,//
            SoContextService context, ProtoInitializer initializer, QuicListen listen,//
            QuicAsyncChannelHandshake handshake) {
        this.channelId = context.nextID();
        this.localAddress = handshakeData.getLocalAddr();
        this.paths = new QuicPaths(new QuicPeerPath(ownerUdp, handshakeData.getLocalAddr(), handshakeData.getRemoteAddr(), new QuicPathValidator()));
        this.clientMode = listen == null;
        this.streamNumbers = new QuicStreamIds(this.clientMode);
        this.quicSoConfig = soConfig;
        this.ownerUdp = ownerUdp;
        this.forListen = listen;
        this.initializer = initializer;
        this.context = context;
        this.handshake = handshake;
        this.paths.active().lastLocalCid = handshake.getLocalCid();
        this.clientMigration = new QuicClientMigration(this, this.paths, handshakeData.preferredAddress);
        this.closed = new AtomicBoolean(false);
        this.lastActivityTime = System.currentTimeMillis();
        this.idleTimer = handshake.connectionIdleTimer(handshakeData.getPeerMaxIdleTimeout());
        //
        QuicTlsEngine tls = handshake.getTlsEngine();
        this.localParameters = handshake.localParameters;
        long peerLimit = handshakeData.getDatagramMaxDataSize();
        long localLimit = tls == null ? Math.min(peerLimit, soConfig.getTpInitialDatagramFrameMaxData()) : this.localParameters.getDatagramFrameSize();
        this.datagrams = new QuicDatagramEndpoint(this, this.closed, context, initializer, soConfig, localLimit, tls == null ? localLimit : peerLimit);
        this.streamLimits = new QuicStreamLimits(handshakeData, this.localParameters);
        //
        this.streamIds = ConcurrentHashMap.newKeySet();
        this.streamMap = new ConcurrentHashMap<>();
        this.streamStates = new ConcurrentHashMap<>();
        //
        // Initialize ACK tracking, loss detection, congestion control, and flow control components.
        this.ackTracker = new QuicAckTracker();
        this.sentPacketTracker = handshake.getSentPacketTracker();
        this.sentPacketTracker.setApplicationAckDelay(handshake.getPeerMaxAckDelay());
        this.congestionControl = this.sentPacketTracker.getCongestionControl();
        long probeLimit = Math.min(handshakeData.getPeerMaxUdpPayloadSize(), QuicPathMtuDiscovery.CONSERVATIVE_UDP_LIMIT);
        this.pathMtu = tls != null && probeLimit > QuicPathValidator.MIN_PATH_DATAGRAM && QuicProvider.preventsIpFragmentation(ownerUdp) ? new QuicPathMtuDiscovery(probeLimit, () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime()), this.sentPacketTracker::getApplicationProbeTimeout) : null;
        this.flowControl = new QuicFlowControl(this.localParameters.getMaxData());

        this.credit = new QuicConnectionCredit(handshakeData.getPeerMaxData(), this.localParameters.getMaxData(), this.flowControl);
        this.blockedWriters = new QuicBlockedWriters(this, this.credit);
        this.postHandshakeCrypto = new QuicPostHandshakeCrypto(clientMode, this.handshake.isSslEnabled());
        this.cidManager = new QuicConnectionIdManager(handshake.getLocalCid(), handshake.getRemoteCid(), handshake.getLocalCid().length, handshake.getPeerStatelessResetToken(), handshake.initialCidUsedAddress(), ownerUdp, handshakeData.preferredConnectionId, handshakeData.preferredResetToken);
        this.cidManager.setInitialLocal(this.paths.active().local);
        this.packetSender = new QuicApplicationPacketSender(clientMode, this.handshake, this.ackTracker, this.sentPacketTracker, this.cidManager, this.pathMtu);
        this.recovery = new QuicApplicationRecovery(this, this.paths, this.pathMtu, this.packetSender, this.pings, this.pendingControls, this.clientMigration, this.blockedWriters);
        this.frames = new QuicApplicationFrames(this, this.recovery, this.blockedWriters, this.datagrams, this.streamLimits, this.postHandshakeCrypto, new QuicPathFrameReceiver(this, this.paths, this.cidManager));
        this.messageWriting = new AtomicBoolean(false);
        byte[] handshakeDone = handshake.takePendingHandshakeDone();
        if (handshakeDone != null) {
            this.pendingControls.offer(handshakeDone, null, null, false);
        }
    }

    void startRecovery() {
        long streamTimeout = this.quicSoConfig.getStreamIdleTimeoutMs();
        scheduleIdle(streamTimeout > 0 && !this.streamStates.isEmpty() ? streamTimeout : Long.MAX_VALUE);
        this.recovery.start();
    }

    private void scheduleIdle(long streamDelayMillis) {
        IdleTask previous;
        IdleTask next;
        synchronized (this) {
            if (!isOpen() || !this.handshake.canUseApplicationData() || this.quicChannel == null) {
                return;
            }

            long delay = Math.min(streamDelayMillis, this.idleTimer.remainingMillis(this.sentPacketTracker.getApplicationProbeTimeout()));
            if (delay == Long.MAX_VALUE) {
                return;
            }

            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.min(Integer.MAX_VALUE, delay));
            previous = this.idleTask;
            if (previous != null && previous.deadlineNanos - deadline <= 0) {
                return;
            }

            next = new IdleTask(delay, deadline);
            this.idleTask = next;
        }
        if (previous != null && previous.future != null) {
            previous.future.cancel(false);
        }
        Future<?> future = this.context.submitSoTask(next, this);
        boolean obsolete;
        synchronized (this) {
            next.future = future;
            obsolete = this.idleTask != next;
        }
        if (obsolete) {
            future.cancel(false);
        }
        future.onFailed(failed -> {
            boolean current;
            synchronized (QuicChannelAsync.this) {
                current = idleTask == next;
                if (current) {
                    idleTask = null;
                }
            }
            if (current) {
                IOUtils.closeQuietly(QuicChannelAsync.this);
            }
        });
    }

    private final class IdleTask extends DefaultSoTask {
        private final    long      deadlineNanos;
        private volatile Future<?> future;

        private IdleTask(long delay, long deadlineNanos) {
            this.deadlineNanos = deadlineNanos;
            delayTask((int) Math.max(1, Math.min(Integer.MAX_VALUE, delay)), TimeUnit.MILLISECONDS);
        }

        @Override
        protected void doWork(int retryCnt) {
            boolean expired;
            synchronized (QuicChannelAsync.this) {
                finishTask();
                if (idleTask != this) {
                    return;
                }

                idleTask = null;
                expired = isOpen() && idleTimer.remainingMillis(sentPacketTracker.getApplicationProbeTimeout()) == 0;
                if (expired) {
                    closed.set(true);
                }
            }
            if (expired) {
                finishSilentClose(new QuicIdleTimeoutException("QUIC negotiated connection idle timeout", true));
            } else {
                scheduleIdle(checkStreamIdleTimeouts());
            }
        }
    }

    private void finishSilentClose(SoException failure) {
        releaseRecovery(failure, false);
        try {
            notifyAllChannelsException(failure);
        } finally {
            if (this.clientMode) {
                IOUtils.closeQuietly(this.ownerUdp);
            }
            closeAllStreams();
        }
    }

    private void releaseRecovery(Throwable cause) {
        releaseRecovery(cause, true);
    }

    private void releaseRecovery(Throwable cause, boolean retainCloseRoutes) {
        List<PendingPing> pings;
        List<PendingControl> controls;
        List<BasicFuture<Void>> writers;
        BasicFuture<QuicDatagramChannel> creatingDatagram;
        Runnable activePathNotification;
        List<Runnable> pathNotifications = new ArrayList<>();
        Runnable closeClientPaths;
        IdleTask idle;
        Future<?> recovery;
        long terminalDeadline;
        synchronized (this) {
            if (retainCloseRoutes) {
                terminalDeadline = this.packetSender.closingResponse() == null ? QuicCloseExpiry.deadlineAfter(this.sentPacketTracker.getBackedOffApplicationProbeTimeout()) : this.packetSender.closingResponse().deadline;
            } else {
                terminalDeadline = System.nanoTime();
            }
            creatingDatagram = this.datagrams.detachCreation();
            recovery = this.recovery.detach();
            idle = this.idleTask;
            this.idleTask = null;
            this.handshake.stopRecovery();
            this.handshake.destroyApplicationKeys();
            this.ackTracker.retire();
            this.sentPacketTracker.discardSpace(QuicSentPacketTracker.APPLICATION);
            activePathNotification = this.paths.active().budget.prepareClose(cause);
            closeClientPaths = this.clientMigration.detach(cause, pathNotifications);
            detachPathValidation(this.previousPathProbe, cause, pathNotifications);
            detachPathValidation(this.paths.alternate(), cause, pathNotifications);
            detachPathValidation(this.paths.fallback(), cause, pathNotifications);
            this.previousPathProbe = null;
            this.paths.clearAlternates();
            this.currentAddressTokenFrame = null;
            controls = this.pendingControls.detachAll();
            this.postHandshakeCrypto.finishReceiving();
            pings = this.pings.detachAll();
            writers = this.blockedWriters.detach();
        }
        retireLocalRoutes(terminalDeadline);
        closeClientPaths.run();
        for (Runnable notification : pathNotifications) {
            try {
                notification.run();
            } catch (Throwable callbackFailure) {
                logger.error("QUIC path validation failure listener threw", callbackFailure);
            }
        }
        if (creatingDatagram != null) {
            try {
                creatingDatagram.failed(cause);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC DATAGRAM initialization failure listener threw", callbackFailure);
            }
        }
        for (BasicFuture<Void> writer : writers) {
            QuicBlockedWriters.notifyCreditWriter(writer);
        }
        if (recovery != null) {
            try {
                recovery.cancel(false);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC recovery cancellation listener threw", callbackFailure);
            }
        }
        if (activePathNotification != null) {
            try {
                activePathNotification.run();
            } catch (Throwable callbackFailure) {
                logger.error("QUIC active path validation listener threw during cleanup", callbackFailure);
            }
        }
        if (idle != null && idle.future != null) {
            try {
                idle.future.cancel(false);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC idle cancellation listener threw", callbackFailure);
            }
        }
        for (PendingControl control : controls)
            completeControl(control.future, cause);
        QuicPings.fail(pings, cause);
    }

    static void detachPathValidation(QuicPeerPath path, Throwable cause, List<Runnable> notifications) {
        if (path != null) {
            Runnable notification = path.budget.prepareClose(cause);
            if (notification != null) {
                notifications.add(notification);
            }
        }
    }

    private void retireLocalRoutes(long deadline) {
        Runnable removeRoutes = this.cidManager.closeLocalRoutes();
        if (removeRoutes == null) {
            return;
        }
        synchronized (this) {
            long remaining = deadline - System.nanoTime();
            if (this.ownerUdp.isOpen() && remaining > 0) {
                // Route expiry uses the close deadline and runs independently of application callbacks.
                this.terminalExpiry = this.context.submitSoTask(new QuicCloseExpiry(deadline), this);
                this.terminalExpiry.onFinal(done -> {
                    synchronized (this) {
                        this.terminalExpiry = null;
                        this.packetSender.clearClosingResponse();
                    }
                    removeRoutes.run();
                });
                return;
            }
            this.packetSender.clearClosingResponse();
        }
        removeRoutes.run();
    }

    /**
     * Sets the back-reference to the connection-level QuicChannel, called by the
     * {@link QuicChannel} constructor.
     */
    void setQuicChannel(QuicChannel quicChannel) {
        this.quicChannel = quicChannel;
    }

    /**
     * Returns the handshake handler associated with the current connection.
     */
    QuicAsyncChannelHandshake getHandshake() {
        return this.handshake;
    }

    @Override
    public long getChannelId() {
        return this.channelId;
    }

    @Override
    public QuicSoConfig getSoConfig() {
        return this.quicSoConfig;
    }

    public boolean isClientMode() {
        return this.clientMode;
    }

    @Override
    public SocketAddress getLocalAddress() {
        return this.paths.active().local;
    }

    @Override
    public SocketAddress getRemoteAddress() {
        return this.paths.active().address;
    }

    synchronized QuicPeerPath clientReceivePath(DatagramChannel socket, SocketAddress source) {
        return this.clientMigration.clientReceivePath(socket, source);
    }

    void probePreferredAddress() {
        this.clientMigration.probePreferredAddress();
    }

    QuicPeerPath incomingPath(SocketAddress address) {
        return incomingPath(this.ownerUdp, this.localAddress, address);
    }

    synchronized QuicPeerPath incomingPath(DatagramChannel socket, SocketAddress address) {
        return incomingPath(socket, QuicPeerPath.localAddressOf(socket), address);
    }

    synchronized QuicPeerPath incomingPath(DatagramChannel socket, SocketAddress local, SocketAddress address) {
        QuicPeerPath previousAlternate = this.paths.alternate();
        QuicPeerPath incoming = this.paths.incoming(socket, local, address);
        if (!this.clientMode && previousAlternate != null && previousAlternate != this.paths.alternate() && !isLiveControlPath(previousAlternate)) {
            // Dispatch starts recovery after accounting for the incoming packet on its path.
            this.recovery.enqueue(retireUnusedPathCids());
        }
        return incoming;
    }

    synchronized boolean selectsPeerPath(QuicPeerPath source, long packetNumber, byte[] payload, byte[] localCid) throws QuicException {
        return this.paths.selectsPeerPath(source, packetNumber, payload, localCid);
    }

    void probePeerPath(QuicPeerPath path, byte[] payload) throws QuicException {
        byte[] challenge;
        synchronized (this) {
            if (!isOpen() || !this.handshake.isSslEnabled() || !this.handshake.isEstablished() || this.paths.failed() || path != this.paths.alternate() || path == this.paths.active() || path.budget.isValidated() || path.reverseProbeStarted || path.budget.hasPendingChallenge() || paths.mtuUnusable(path) || QuicPacket.containsNonProbingFrame(payload)) {
                return;
            }
            // RFC 9000 §9.6.3: validate the source of a probe without selecting it for application data.
            path.reverseProbeStarted = true;
            challenge = path.budget.initiateChallenge(null, this.sentPacketTracker.getPathValidationProbeTimeout());
        }
        sendPathValidationChallenge(challenge, null, path);
    }

    synchronized void usePeerPath(QuicPeerPath path, List<Runnable> notifications) {
        if (this.previousPathProbe != null) {
            Runnable cancellation = this.previousPathProbe.budget.prepareClose(new IOException("Previous path validation superseded by migration"));
            if (cancellation != null) {
                notifications.add(cancellation);
            }
            this.previousPathProbe = null;
        }
        this.paths.retainActiveAsAlternate();
        Runnable notification = this.paths.active().budget.prepareClose(new IOException("Path validation superseded by migration"));
        if (notification != null) {
            notifications.add(notification);
        }
        path.priorPathPtoMillis = this.sentPacketTracker.getPathValidationProbeTimeout();
        selectPath(path);
    }

    void selectPath(QuicPeerPath path) {
        if (this.paths.active().budget.isValidated() && (this.pathMtu == null || !this.pathMtu.isUnusable())) {
            this.paths.retainActiveAsFallback();
        }
        synchronized (this.handshake) {
            byte[] destination = this.cidManager.cidForPeerAddress(path.socket, path.local, path.address, true);
            // RFC 9000 §9.5 allows reuse after rebinding when the inbound DCID is unchanged.
            path.needsCid = destination == null && (this.paths.active().socket != path.socket || !this.paths.active().local.equals(path.local) || !Arrays.equals(this.paths.active().lastLocalCid, path.lastLocalCid));
            if (destination != null) {
                this.handshake.useRemoteApplicationCid(destination);
            }
            boolean sameIp = this.paths.active().socket == path.socket && this.paths.active().local.equals(path.local) && this.paths.active().address instanceof InetSocketAddress previous && path.address instanceof InetSocketAddress next && previous.getAddress() != null && previous.getAddress().equals(next.getAddress());
            if (this.pathMtu != null) {
                this.pathMtu.reset();
                this.congestionControl.updateMaxDatagramSize(this.pathMtu.currentSize());
            }
            this.sentPacketTracker.selectPath(sameIp);
            path.resetOnAddressValidation = !sameIp;
            this.currentAddressTokenFrame = null;
            this.paths.use(path);
        }
    }

    void abandonPeerPath(QuicPeerPath failed) {
        abandonPeerPath(failed, false);
    }

    void abandonPeerPath(QuicPeerPath failed, boolean mtuFailure) {
        boolean signalClose = mtuFailure || !this.handshake.isSslEnabled();
        synchronized (this) {
            if (failed != this.paths.active() || isClosed() || this.paths.failed()) {
                return;
            }
            QuicPeerPath fallback = this.paths.fallbackFor(failed);
            if (fallback != null) {
                this.paths.retainActiveAsAlternate();
                selectPath(fallback);
                this.paths.clearFallback();
                return;
            }
            this.paths.commitFailure();
            if (!signalClose) {
                // RFC 9000 §9.3.2: discard connection state if there is no validated path to resume.
                this.closed.set(true);
            }
        }
        String reason = "No validated QUIC path available";
        if (signalClose) {
            closeWithError(QuicErrorCode.NO_VIABLE_PATH, reason, null);
        } else {
            finishSilentClose(new QuicConnectionCloseException(QuicErrorCode.NO_VIABLE_PATH, reason));
        }
    }

    void maintainPreviousPath(QuicPeerPath path, long nowNanos) {
        byte[] retry;
        synchronized (this) {
            if (previousPathProbe != path) {
                return;
            }
            if (path.budget.hasPendingChallenge() && !path.budget.challengeExpired(nowNanos)) {
                retry = path.budget.prepareProbeRetry(nowNanos);
                if (retry == null) {
                    return;
                }
            } else {
                previousPathProbe = null;
                this.paths.forget(path);
                this.recovery.enqueue(retireUnusedPathCids());
                retry = null;
            }
        }
        if (retry != null) {
            sendPathValidationChallenge(retry, null, path);
        } else {
            path.budget.checkTimeouts(nowNanos);
        }
    }

    void startMigratedPathValidation(QuicPeerPath path) {
        byte[] challenge;
        byte[] previousChallenge = null;
        QuicPeerPath previous;
        List<byte[]> retireCids;
        synchronized (this) {
            if (this.closed.get() || this.paths.failed() || this.paths.active() != path) {
                return;
            }
            long ptoMillis = Math.max(path.priorPathPtoMillis, this.sentPacketTracker.getPathValidationProbeTimeout());
            previous = this.paths.alternate();
            if (previous != null && previous != path) {
                this.previousPathProbe = previous;
                previousChallenge = previous.budget.initiateChallenge(null, ptoMillis);
            }
            challenge = path.budget.isValidated() ? null : path.budget.initiateChallenge(null, ptoMillis);
            retireCids = retireUnusedPathCids();
        }
        try {
            offerLocalConnectionId();
        } catch (QuicStatelessResetTokens.ClosedException closed) {
            return;
        }
        if (previousChallenge != null) {
            sendPathValidationChallenge(previousChallenge, null, previous);
        }
        if (challenge != null) {
            sendPathValidationChallenge(challenge, null, path);
        } else {
            sendAddressTokenForPath(path);
        }
        retireCids.forEach(frame -> sendControlFrame(frame, null));
    }

    public SoContextService getContext() {
        return this.context;
    }

    public ProtoInitializer getInitializer() {
        return this.initializer;
    }

    public NetListen getForListen() {
        return this.forListen;
    }

    synchronized long negotiatedPeerDataLimit() {
        return this.handshake.isSslEnabled() ? this.credit.peerLimit() : this.credit.maximum();
    }

    synchronized long connectionReceiveLimit() {
        return this.handshake.isSslEnabled() ? this.credit.receiveLimit() : this.credit.maximum();
    }

    synchronized long streamReceiveLimitForUpdate(QuicStreamChannel channel) {
        if (!this.handshake.isSslEnabled()) {
            return channel.getMaxDataSize();
        }
        long streamId = channel.getStreamId();
        QuicStreamState stream = this.streamStates.get(streamId);
        if (stream == null || (streamId & 2) != 0 && !isReceiveOnlyStream(streamId)) {
            throw new IllegalStateException("QUIC stream has no initialized receive direction");
        }
        return stream.receiveWindow.limit();
    }

    public long getPeerDatagramMaxData() {
        return this.datagrams.getPeerFrameLimit();
    }

    boolean supportsDatagram() {
        return this.datagrams.isNegotiated();
    }

    public long getPeerMaxStreamsBidi() {
        return this.streamLimits.peerCount(true);
    }

    public long getPeerMaxStreamsUni() {
        return this.streamLimits.peerCount(false);
    }

    /**
     * Returns the most recent activity time of the current connection in epoch milliseconds.
     */
    long getLastActivityTime() {
        return this.lastActivityTime;
    }

    /**
     * Returns the ACK tracker used by the current connection.
     */
    QuicAckTracker getAckTracker() {
        return this.ackTracker;
    }

    /**
     * Returns the sent-packet tracker used for loss detection.
     */
    QuicSentPacketTracker getSentPacketTracker() {
        return this.sentPacketTracker;
    }

    /**
     * Returns the congestion controller of the current connection.
     */
    QuicCongestionControl getCongestionControl() {
        return this.congestionControl;
    }

    /**
     * Returns the flow-control tracker of the current connection.
     */
    QuicFlowControl getFlowControl() {
        return this.flowControl;
    }

    /**
     * Returns the Connection ID manager.
     */
    QuicConnectionIdManager getCidManager() {
        return this.cidManager;
    }

    /**
     * Returns the path validator.
     */
    QuicPeerPath alternatePath() {
        return this.paths.alternate();
    }

    QuicPeerPath validatedFallback() {
        return this.paths.fallback();
    }

    QuicPeerPath previousPathProbe() {
        return this.previousPathProbe;
    }

    QuicPeerPath preferredProbe() {
        return this.clientMigration.preferredProbe();
    }

    synchronized boolean hasPendingControls() {
        return !this.pendingControls.isEmpty();
    }

    DatagramChannel ownerUdp() {
        return this.ownerUdp;
    }

    QuicPathValidator getPathValidator() {
        return this.paths.active().budget;
    }

    /**
     * Returns whether the current connection has been closed.
     */
    boolean isClosed() {
        return this.closed.get();
    }

    synchronized boolean handleTerminalDatagram(SocketAddress source, int size) {
        return handleTerminalDatagram(this.paths.active().local, source, size);
    }

    synchronized boolean handleTerminalDatagram(SocketAddress local, SocketAddress source, int size) {
        QuicClosingResponse response = this.packetSender.closingResponse();
        if (response == null) {
            return this.closed.get();
        }
        response.reply(this.ownerUdp, local, source, size);
        return true;
    }

    synchronized QuicAsyncChannelHandshake.TerminalRoute takeUnpublishedClosingRoute() {
        QuicClosingResponse response = this.packetSender.closingResponse();
        this.packetSender.clearClosingResponse();
        return response == null ? this.handshake.terminalRoute() : new QuicAsyncChannelHandshake.TerminalRoute(this.handshake.getQuicVersion().getVersion(), response);
    }

    synchronized Future<?> terminalExpiry() {
        return this.terminalExpiry;
    }

    void discardTerminalRoute() {
        Future<?> expiry;
        synchronized (this) {
            expiry = this.terminalExpiry;
            this.packetSender.clearClosingResponse();
        }
        if (expiry != null) {
            expiry.cancel(false);
        }
    }

    /**
     * Tests the entire UDP datagram against tokens used at its source, regardless of header form.
     */
    boolean matchesStatelessResetToken(byte[] datagram, SocketAddress source) {
        if (datagram == null || datagram.length < 21) {
            return false;
        }
        byte[] token = new byte[16];
        System.arraycopy(datagram, datagram.length - 16, token, 0, 16);
        return this.cidManager.isStatelessReset(token, source);
    }

    /**
     * Enters the draining period (RFC 9000 §10.2.2 / §10.3.1) without transmitting any additional
     * frames. Used when a received packet has been identified as a Stateless Reset.
     */
    void enterDrainingSilently(String reason) {
        logger.warn("[QUIC] entering draining period: " + reason);
        enterDraining(new QuicConnectionCloseException(QuicErrorCode.NO_ERROR, reason));
    }

    void enterDraining(QuicConnectionCloseException cause) {
        synchronized (this) {
            this.packetSender.clearClosingResponse();
            if (!this.closed.compareAndSet(false, true)) {
                return;
            }
        }
        releaseRecovery(cause);
        try {
            notifyAllChannelsException(cause);
        } finally {
            if (this.clientMode) {
                IOUtils.closeQuietly(this.ownerUdp);
            }
            closeAllStreams();
        }
    }

    /**
     * Returns the number of active streams on the current connection.
     */
    int retainedStreamStateCount() {
        return this.streamStates.size();
    }

    synchronized long releasedReceiveCredit() {
        return this.credit.released();
    }

    synchronized int retainedReassemblers() {
        return this.streamInput.size();
    }

    synchronized boolean hasReassembler(long streamId) {
        return this.streamInput.get(streamId) != null;
    }

    int retainedReceivePages() {
        return this.streamInput.retainedPages();
    }

    boolean hasRetiredStream(long streamId) {
        return this.retiredStreams.contains(streamId);
    }

    boolean matchesRetiredStreamFinalSize(long streamId, long end, boolean fin) {
        return this.retiredStreams.matchesFinalSize(streamId, end, fin);
    }

    int getActiveStreamCount() {
        return this.streamMap.size();
    }

    synchronized boolean hasPendingPing(long packetNumber) {
        return this.pings.contains(packetNumber);
    }

    synchronized boolean hasDatagramPriority(int priority) {
        return this.sendPriority.hasDatagramPriority(priority);
    }

    synchronized int waitingCreditWriterCount() {
        return this.blockedWriters.size();
    }

    int activeMessageWriterCount() {
        synchronized (this.messageWriters) {
            return this.messageWriters.size();
        }
    }

    /**
     * Returns the number of PING requests currently still in flight.
     */
    int getPendingPingCount() {
        return this.pings.sentCount();
    }

    //

    /**
     * Updates the connection-level MAX_DATA limit to the given value if it is larger than the
     * current one.
     */
    public void updateGlobalMaxDataSize(long globalMaxDataSize) {
        this.credit.raiseMaximum(globalMaxDataSize);
    }

    /**
     * Applies transport parameters negotiated from the peer's handshake data.
     */
    public void updateInitConfigData(QuicInitConfigData initConfigData) {
        if (this.closed.get() || initConfigData == null) {
            return;
        }

        if (initConfigData.getPeerMaxData() > 0) {
            this.credit.raiseMaximum(initConfigData.getPeerMaxData());
        }
        this.streamLimits.updatePeerParameters(initConfigData);
        // datagramMaxDataSize is negotiated during the handshake, see RFC 9221 §3, and is not updated dynamically here.
    }

    public Set<Long> getStreamIds() {
        return Collections.unmodifiableSet(this.streamIds);
    }

    boolean isStreamChannelMode() {
        return this.quicSoConfig.isStreamChannelMode();
    }

    private boolean isMessageMuxMode() {
        return this.quicSoConfig.isMessageMuxMode();
    }

    public QuicStreamChannel findStream(long streamId) {
        return this.streamMap.getOrDefault(streamId, null);
    }

    PreparedQuicMessage prepareMessageWrite(QuicMessage message) throws Throwable {
        if (message == null) {
            throw new IllegalArgumentException("message is null.");
        }
        if (!this.isMessageMuxMode()) {
            throw new IllegalStateException("QUIC message mux mode is disabled.");
        }

        if (message.streamId() < 0) {
            throw new IllegalArgumentException("A connection-level write requires a stream ID");
        }
        QuicStreamState state = this.ensureOutboundMessageStreamState(message.streamId());
        ByteBuf byteBuf = message.content();
        byte[] data = byteBuf != null ? byteBuf.asByteArray() : new byte[0];
        return new PreparedQuicMessage(state, data, message.isFin());
    }

    private QuicStreamState ensureOutboundMessageStreamState(long streamId) throws Throwable {
        checkStreamLimitBeforeRegistration(streamId);
        try {
            synchronized (this.streamMap) {
                QuicStreamState state = this.streamStates.get(streamId);
                if (state != null) {
                    return state;
                }
                boolean clientInitiated = (streamId & 0x01) == 0;
                if (this.clientMode != clientInitiated && (streamId < 0 || (streamId & 2) != 0 || !this.streamNumbers.wasPeerOpened(streamId))) {
                    throw new IllegalStateException("Peer-initiated stream " + streamId + " has not been opened yet.");
                }
                return registerStreamStateLocked(streamId, false);
            }
        } catch (StreamLimitViolation failure) {
            closeWithError(QuicErrorCode.STREAM_LIMIT_ERROR, failure.getMessage(), null);
            throw failure;
        }
    }

    private QuicStreamState ensureInboundStreamState(long streamId, int frameType) throws Throwable {
        checkStreamLimitBeforeRegistration(streamId);
        try {
            synchronized (this.streamMap) {
                QuicStreamState state = this.streamStates.get(streamId);
                if (state == null) {
                    state = registerStreamStateLocked(streamId, false);
                }
                if (this.handshake.isSslEnabled() && this.clientMode != ((streamId & 1) == 0)) {
                    this.streamNumbers.recordPeerOpen(streamId);
                }
                return state;
            }
        } catch (StreamLimitViolation failure) {
            closeWithError(QuicErrorCode.STREAM_LIMIT_ERROR, frameType, failure.getMessage(), null);
            throw failure;
        }
    }

    void prepareStreamControl(long streamId, int frameType) throws Throwable {
        if (!this.handshake.isSslEnabled() || streamId < 0 || this.streamStates.containsKey(streamId)) {
            return;
        }
        boolean local = this.clientMode == ((streamId & 1) == 0);
        boolean uni = (streamId & 2) != 0;
        if (uni && local != (frameType == QuicFrameType.RESET_STREAM)) {
            return;
        }
        synchronized (this.streamMap) {
            boolean opened = local ? localStreamWasOpened(streamId) : this.streamNumbers.wasPeerOpened(streamId);
            if (opened && !this.retiredStreams.contains(streamId)) {
                registerStreamStateLocked(streamId, false);
            }
        }
    }

    private void checkStreamLimitBeforeRegistration(long streamId) {
        if (streamId >= 0 && streamId <= MAX_STREAM_ID && this.handshake.isSslEnabled() && this.clientMode == ((streamId & 1) == 0)) {
            checkLocalStreamLimit(streamId, (streamId & 2) == 0);
        }
    }

    long allocateStreamId(boolean bidi) {
        return this.streamNumbers.allocateLocal(bidi, id -> checkLocalStreamLimit(id, bidi));
    }

    void checkLocalStreamLimit(long streamId, boolean bidi) {
        long limit;
        byte[] blocked = null;
        synchronized (this) {
            limit = this.streamLimits.peerCount(bidi);
            if (streamId <= MAX_STREAM_ID && (streamId >>> 2) < limit) {
                return;
            }
            if (streamId <= MAX_STREAM_ID && this.handshake.isSslEnabled()) {
                blocked = this.streamLimits.blockedFrame(bidi, limit);
            }
        }
        if (blocked != null) {
            sendControlFrame(blocked, null);
        }
        throw new IllegalStateException("QUIC peer stream limit exceeded: " + limit);
    }

    QuicStreamState registerStreamState(long streamId, boolean failIfExists) throws Throwable {
        checkStreamLimitBeforeRegistration(streamId);
        try {
            synchronized (this.streamMap) {
                return registerStreamStateLocked(streamId, failIfExists);
            }
        } catch (StreamLimitViolation failure) {
            closeWithError(QuicErrorCode.STREAM_LIMIT_ERROR, failure.getMessage(), null);
            throw failure;
        }
    }

    private static final class StreamLimitViolation extends IllegalStateException {
        StreamLimitViolation(String message) {
            super(message);
        }
    }

    private QuicStreamState registerStreamStateLocked(long streamId, boolean failIfExists) throws Throwable {
        if (this.closed.get()) {
            throw new SoCloseException("Channel is closed");
        }

        QuicStreamState existing = this.streamStates.get(streamId);
        if (existing != null) {
            if (failIfExists) {
                throw new IllegalStateException("Stream " + streamId + " already exists");
            }
            return existing;
        }

        if (this.retiredStreams.contains(streamId)) {
            throw new IllegalStateException("QUIC stream " + streamId + " is retired");
        }
        boolean clientInitiated = (streamId & 0x01) == 0;
        boolean locallyInitiated = (this.clientMode == clientInitiated);
        boolean bidi = (streamId & 0x02) == 0;
        if (streamId < 0 || streamId > MAX_STREAM_ID) {
            throw new IllegalArgumentException("QUIC stream ID is outside the 62-bit range");
        }
        long streamIndex = streamId >>> 2;
        if (!locallyInitiated) {
            long ourLimit;
            synchronized (this) {
                ourLimit = this.streamLimits.advertisedCount(bidi);
            }
            if (streamIndex >= ourLimit) {
                String violation = "Remote stream " + streamId + " exceeds the advertised stream count " + ourLimit;
                throw new StreamLimitViolation(violation);
            }
        }

        QuicStreamState streamState = this.streamLimits.newStream(streamId, locallyInitiated, bidi);
        if (locallyInitiated && this.handshake.isSslEnabled()) {
            this.streamNumbers.reserveLocal(streamId);
        }
        this.streamStates.put(streamId, streamState);
        this.streamIds.add(streamId);
        if (isMessageMuxMode() && this.handshake.isSslEnabled()) {
            armStreamIdle();
        }
        return streamState;
    }

    public QuicDatagramChannel onlyGetDatagramChannel() {
        return this.datagrams.getChannel();
    }

    void setStreamInitializer(ProtoInitializer initializer) {
        this.streamInitializer = initializer;
    }

    /**
     * Creates a new QUIC stream channel with the given stream ID.
     */
    public Future<QuicStreamChannel> newStreamChannel(long streamId) {
        return newStreamChannel(streamId, null);
    }

    Future<QuicStreamChannel> newStreamChannel(long streamId, ProtoInitializer initializer) {
        return newStreamChannel(streamId, 0, initializer);
    }

    private Future<QuicStreamChannel> newStreamChannel(long streamId, int frameType, ProtoInitializer initializer) {
        if (this.isMessageMuxMode()) {
            return Futures.buildFailed(new IllegalStateException("Stream channels are disabled in QUIC message mux mode."));
        }

        QuicStreamState state;
        StreamCreation creation;
        try {
            checkStreamLimitBeforeRegistration(streamId);
            synchronized (this.streamMap) {
                if (this.closed.get()) {
                    throw new SoCloseException("Channel is closed");
                }
                if (streamId < 0) {
                    throw new IllegalArgumentException("Stream ID must be non-negative: " + streamId);
                }
                if (this.quicChannel == null) {
                    throw new IllegalStateException("QuicChannel not yet created; handshake may not be complete");
                }
                state = this.registerStreamStateLocked(streamId, true);
                creation = new StreamCreation();
                this.streamCreations.put(streamId, creation);
            }
        } catch (Throwable failure) {
            if (failure instanceof StreamLimitViolation) {
                closeWithError(QuicErrorCode.STREAM_LIMIT_ERROR, frameType, failure.getMessage(), null);
            }
            return Futures.buildFailed(failure);
        }
        initializeStreamChannel(state, creation, initializer);
        return creation.future;
    }

    QuicStreamChannel initializeRegisteredStream(QuicStreamState state) {
        return initializeRegisteredStream(state, null);
    }

    private QuicStreamChannel initializeRegisteredStream(QuicStreamState state, QuicStopSendingException stop) {
        StreamCreation creation;
        boolean initialize = false;
        synchronized (this.streamMap) {
            QuicStreamChannel stream = this.streamMap.get(state.streamId);
            if (stream != null) {
                return stream;
            }
            if (this.closed.get()) {
                return null;
            }
            creation = this.streamCreations.get(state.streamId);
            if (creation == null) {
                creation = new StreamCreation();
                this.streamCreations.put(state.streamId, creation);
                initialize = true;
            } else {
                if (stop != null) {
                    creation.pendingStop = stop;
                    creation.peerInputPending = true;
                }
                return null;
            }
        }

        if (initialize) {
            initializeStreamChannel(state, creation, null);
        }
        QuicStreamChannel result = creation.future.getResult();
        if (result == null && creation.future.isDone() && !this.closed.get()) {
            closeWithError(QuicErrorCode.INTERNAL_ERROR, "Cannot configure QUIC stream", null);
        }
        return result;
    }

    private void initializeStreamChannel(QuicStreamState state, StreamCreation creation, ProtoInitializer initializer) {
        QuicStreamChannel stream = null;
        QuicStreamResetException pendingReset;
        try {
            long channelId = this.context.nextID();
            QuicStreamChannelAsync async = new QuicStreamChannelAsync(channelId, state.streamId, this.quicChannel, this.context);
            ProtoInitializer defaultInitializer = this.streamInitializer;
            if (initializer == null) {
                initializer = defaultInitializer != null ? defaultInitializer : this.initializer;
            }
            stream = new QuicStreamChannel(this.quicChannel, async, initializer, state.getMaxDataSize());
            if (stream.isClose()) {
                throw new SoCloseException("Stream channel closed during initialization");
            }
            this.context.initChannel(stream, true);
            synchronized (this.streamMap) {
                if (stream.isClose() || this.closed.get() || this.streamCreations.get(state.streamId) != creation || this.streamStates.get(state.streamId) != state) {
                    throw new SoCloseException("Connection or stream closed while creating a stream channel");
                }
                pendingReset = creation.pendingReset;
                creation.pendingReset = null;
                if (pendingReset != null) {
                    stream.markPeerInputReset();
                }
                this.streamMap.put(state.streamId, stream);
                this.streamCreations.remove(state.streamId);
            }
            armStreamIdle();
            try {
                creation.future.completed(stream);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC stream initialization listener threw", callbackFailure);
            }
            if (creation.pendingStop != null && !this.closed.get()) {
                this.context.notifySndChannelException(stream.getChannelId(), false, creation.pendingStop);
            }
            QuicStreamReassembler pending = this.streamInput.get(state.streamId);
            if (pending != null) {
                this.streamInput.deliver(state.streamId, state, pending, stream);
                sendReceiveCredits(state);
            }
            if (pendingReset != null && !this.closed.get()) {
                this.context.notifyRcvChannelException(stream.getChannelId(), false, pendingReset);
                finishReceiveDelivery(state);
            }
        } catch (Throwable failure) {
            boolean peerInputPending;
            synchronized (this.streamMap) {
                this.streamCreations.remove(state.streamId, creation);
                peerInputPending = creation.peerInputPending;
            }
            if (stream != null) {
                try {
                    stream.abortInitialization();
                    stream.closeNow();
                } catch (Throwable closeFailure) {
                    if (closeFailure != failure) {
                        failure.addSuppressed(closeFailure);
                    }
                }
            }
            try {
                creation.future.failed(failure);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC stream initialization failure listener threw", callbackFailure);
            }
            if (peerInputPending && !this.closed.get()) {
                closeWithError(QuicErrorCode.INTERNAL_ERROR, "Stream initialization failed with pending peer data", null);
            }
        }
    }

    private static final class StreamCreation {
        final Thread                         owner  = Thread.currentThread();
        final BasicFuture<QuicStreamChannel> future = new BasicFuture<>();
        QuicStreamResetException pendingReset;
        QuicStopSendingException pendingStop;
        boolean                  peerInputPending;
    }

    Future<QuicDatagramChannel> getOrCreateDatagramChannel() {
        return this.datagrams.open(this.quicChannel);
    }

    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        throw new UnsupportedOperationException("Channels do not support connectTo.");
    }

    @Override
    public boolean isOpen() {
        return !this.closed.get() && this.ownerUdp.isOpen();
    }

    @Override
    public boolean isInputShutdown() {
        return false;
    }

    @Override
    public boolean isOutputShutdown() {
        return false;
    }

    @Override
    public boolean supportsInputShutdown() {
        return false;
    }

    @Override
    public Future<Void> shutdownInput() throws IOException {
        throw new UnsupportedOperationException("Input shutdown is not supported");
    }

    @Override
    public boolean supportsOutputShutdown() {
        return false;
    }

    @Override
    public void shutdownOutput() throws IOException {
        throw new UnsupportedOperationException("Output shutdown is not supported");
    }

    @Override
    public void close() throws IOException {
        if (this.handshake.isSslEnabled() && this.ownerUdp.isOpen() && this.handshake.canUseApplicationData()) {
            byte[] frame = { (byte) QuicFrameType.CONNECTION_CLOSE, (byte) QuicErrorCode.NO_ERROR, 0, 0 };
            sendProtectedClose(QuicErrorCode.NO_ERROR, 0, frame, new SoCloseException("QUIC connection closed"), null);
            return;
        }
        boolean closing;
        synchronized (this) {
            closing = this.closed.compareAndSet(false, true);
        }
        if (closing) {
            releaseRecovery(new SoCloseException("QUIC connection closed"));
            // On the client side, ownerUdp belongs exclusively to this QUIC connection.
            // On the server side, ownerUdp is a shared DatagramChannel managed by NetListen/UdpAsyncServerChannel.
            if (this.clientMode) {
                IOUtils.closeQuietly(this.ownerUdp);
            }
            closeAllStreams();
        }
    }

    private Future<?> closeAllStreams() {
        final QuicDatagramChannel localDatagramChannel;
        final QuicStreamChannel[] localStreams;
        final List<StreamCreation> creatingStreams;

        synchronized (this.streamMap) {
            creatingStreams = new ArrayList<>(this.streamCreations.values());
            this.streamCreations.clear();
            localDatagramChannel = this.datagrams.detachChannel();
            localStreams = this.streamMap.values().toArray(new QuicStreamChannel[0]);

            this.streamMap.clear();
            this.streamStates.clear();
            this.retiredStreams.clear();
            this.streamIds.clear();
        }

        for (StreamCreation creation : creatingStreams) {
            try {
                creation.future.failed(new SoCloseException("Connection closed while creating a stream channel"));
            } catch (Throwable callbackFailure) {
                logger.error("QUIC stream initialization failure listener threw", callbackFailure);
            }
        }

        synchronized (this) {
            this.streamInput.clear();
            this.sendPriority.clear();
        }

        // Phase 1: close the connection-level QuicChannel.
        // Phase 2: submit independent close tasks for each child channel so they can run concurrently.
        return submitChannelClose(this.quicChannel).onFinal(f -> {
            for (QuicStreamChannel stream : localStreams) {
                submitChannelClose(stream);
            }
            if (localDatagramChannel != null) {
                submitChannelClose(localDatagramChannel);
            }
        });
    }

    private Future<?> submitChannelClose(NetChannel channel) {
        Future<?> submitted = this.context.submitSoTask(new CloseQuicChannelTask(channel), channel);
        BasicFuture<NetChannel> closedChannel = new BasicFuture<>();
        submitted.onFinal(result -> {
            if (result.getCause() == null && !result.isCancelled()) {
                closedChannel.completed(channel);
                return;
            }
            // Executor shutdown can reject close tasks. Run cleanup on another worker so a
            // caller holding a stream monitor never closes the parent synchronously.
            ForkJoinPool.commonPool().execute(() -> {
                try {
                    channel.closeNow();
                    closedChannel.completed(channel);
                } catch (Throwable error) {
                    logger.error("Failed to close QUIC channel after task rejection", error);
                    closedChannel.failed(error);
                }
            });
        });
        return closedChannel;
    }

    //

    public void closeWithError(long errorCode, String reason, BasicFuture<QuicChannel> future) {
        closeWithError(errorCode, 0, reason, future);
    }

    void closeWithError(long errorCode, long triggeringFrame, String reason, BasicFuture<QuicChannel> future) {
        sendClose(QuicFrameType.CONNECTION_CLOSE, errorCode, triggeringFrame, reason, future);
    }

    void closeWithApplicationError(long code, String reason, BasicFuture<QuicChannel> future) {
        sendClose(QuicFrameType.CONNECTION_CLOSE_APP, code, 0, reason, future);
    }

    private void sendClose(int type, long errorCode, long triggeringFrame, String reason, BasicFuture<QuicChannel> future) {
        if (reason == null) {
            reason = "";
        }

        byte[] errorCodeBytes = QuicVarInt.encode(errorCode);
        byte[] frameTypeBytes = type == QuicFrameType.CONNECTION_CLOSE ? QuicVarInt.encode(triggeringFrame) : new byte[0];
        boolean encrypted = this.handshake.isSslEnabled();
        if (encrypted) {
            reason = boundedCloseReason(reason, errorCodeBytes.length, frameTypeBytes.length);
        }
        QuicConnectionCloseException cause = new QuicConnectionCloseException(errorCode, reason);

        byte[] reasonBytes = reason.getBytes(StandardCharsets.UTF_8);
        byte[] length = QuicVarInt.encode(reasonBytes.length);
        ByteBuffer encoded = ByteBuffer.allocate(1 + errorCodeBytes.length + frameTypeBytes.length + length.length + reasonBytes.length);
        encoded.put((byte) type).put(errorCodeBytes).put(frameTypeBytes).put(length).put(reasonBytes);
        byte[] frame = encoded.array();
        if (encrypted) {
            sendProtectedClose(errorCode, triggeringFrame, frame, cause, future);
        } else {
            notifyAllChannelsException(cause);
            future = future == null ? new BasicFuture<>() : future;
            future.onFinal(f -> IOUtils.closeQuietly(this));
            this.sendDataFrame(frame, future);
        }
    }

    private void sendProtectedClose(long errorCode, long triggeringFrame, byte[] frame, Throwable cause, BasicFuture<QuicChannel> future) {
        boolean closing;
        Exception failure = null;
        synchronized (this) {
            closing = !this.closed.get();
            if (closing) {
                try {
                    if (!this.handshake.closeBeforeConfirmation(errorCode, triggeringFrame, frame) && (!this.handshake.canUseApplicationData() || sendFrameLocked(frame) == 0)) {
                        failure = new IOException("QUIC close could not be sent");
                    }
                } catch (Exception error) {
                    failure = error;
                }
                this.closed.set(true);
            } else {
                failure = new SoCloseException("Channel is closed");
            }
        }
        try {
            if (closing) {
                if (failure instanceof QuicException && ((QuicException) failure).getErrorCode() == QuicErrorCode.AEAD_LIMIT_REACHED) {
                    failOutput(failure);
                } else {
                    try {
                        releaseRecovery(cause);
                        if (cause instanceof QuicConnectionCloseException error) {
                            notifyAllChannelsException(error);
                        }
                    } finally {
                        if (this.clientMode) {
                            IOUtils.closeQuietly(this.ownerUdp);
                        }
                        closeAllStreams();
                    }
                }
            }
        } finally {
            if (future != null) {
                if (failure == null) {
                    future.completed(this.quicChannel);
                } else {
                    future.failed(failure);
                }
            }
        }
    }

    static String boundedCloseReason(String reason, int errorCodeLength, int frameTypeLength) {
        // Reserve the longest short header (flags, DCID, packet number) and the AEAD tag.
        // Closing can race with a change of CID or packet-number width.
        int maxFrame = QuicPathValidator.MIN_PATH_DATAGRAM - 1 - 20 - 4 - QuicCrypto.GCM_TAG_LENGTH;
        int maxReason = maxFrame - 1 - errorCodeLength - frameTypeLength - QuicVarInt.encodedLength(maxFrame);
        if (reason.length() <= maxReason / 3) {
            return reason;
        }

        CharBuffer input = CharBuffer.wrap(reason);
        StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPLACE).encode(input, ByteBuffer.allocate(maxReason), true);
        return input.hasRemaining() ? reason.substring(0, input.position()) : reason;
    }

    //

    @Override
    public void write(NetChannel channel, SoSndContext wContext) {
        if (!this.isMessageMuxMode()) {
            throw new UnsupportedOperationException("use QuicDatagramChannel or QuicStreamChannelAsync to write.");
        }
        if (wContext.isEmpty()) {
            return;
        }

        do {
            if (!this.messageWriting.compareAndSet(false, true)) {
                return;
            }
            try {
                SoSndData data;
                while ((data = wContext.popData()) != null) {
                    QuicMessageWriteTask.enqueue(this, channel, data);
                }
            } finally {
                this.messageWriting.set(false);
            }
        } while (!wContext.isEmpty());
    }

    void enqueueMessage(NetChannel channel, QuicMessageWriteTask.Entry entry) {
        long streamId = entry.getMessage().streamId();
        QuicMessageWriteTask writer;
        synchronized (this.messageWriters) {
            writer = this.messageWriters.get(streamId);
            if (writer != null) {
                writer.add(entry);
                return;
            }
            writer = new QuicMessageWriteTask(channel, this, streamId);
            writer.add(entry);
            this.messageWriters.put(streamId, writer);
        }
        registerStreamWriter(streamId, entry.getMessage().priority());
        startMessageWriter(writer);
    }

    private void startMessageWriter(QuicMessageWriteTask writer) {
        writer.submit(this.context, writer, result -> {
            Throwable failure = result.getCause();
            if (failure == null && result.isCancelled()) {
                failure = new SoUnfinishedSndException("QUIC stream write was cancelled");
            }
            boolean restart;
            synchronized (this.messageWriters) {
                restart = failure == null && !writer.isEmpty();
                if (!restart) {
                    this.messageWriters.remove(writer.streamId, writer);
                }
            }
            if (restart) {
                startMessageWriter(writer);
            } else {
                unregisterStreamWriter(writer.streamId);
                if (failure != null) {
                    writer.failRemaining(failure);
                }
            }
        });
    }

    synchronized void registerStreamWriter(long streamId, int priority) {
        this.sendPriority.registerStream(streamId, priority);
    }

    synchronized void updateStreamPriority(long streamId, int priority) {
        this.sendPriority.updateStream(streamId, priority);
    }

    synchronized void unregisterStreamWriter(long streamId) {
        this.sendPriority.unregisterStream(streamId);
    }

    synchronized void registerDatagramPriority(int priority) {
        this.sendPriority.registerDatagram(priority);
    }

    synchronized void clearDatagramPriority() {
        this.sendPriority.clearDatagram();
    }

    synchronized boolean datagramHasPriorityTurn(int priority) {
        return this.sendPriority.canSendDatagram(priority, this::isStreamWritable);
    }

    synchronized boolean streamHasPriorityTurn(long streamId) {
        return this.sendPriority.canSendStream(streamId, this::isStreamWritable);
    }

    private boolean isStreamWritable(long streamId) {
        QuicStreamState stream = this.streamStates.get(streamId);
        return stream != null && !stream.sendReset && !stream.finSent && this.credit.sendAllowance(stream, stream.getSendOffset()) > 0;
    }

    static class PreparedQuicMessage {
        private final QuicStreamState state;
        private final byte[]          data;
        private final boolean         fin;
        private       int             offset;

        private PreparedQuicMessage(QuicStreamState state, byte[] data, boolean fin) {
            this.state = state;
            this.data = data;
            this.fin = fin;
        }

        boolean isLast() {
            return this.offset == this.data.length;
        }

        long streamId() {
            return this.state.streamId;
        }

        int write(QuicChannelAsync connection, NetChannel channel, PacingRetry retry) throws Exception {
            retry.offeredBytes = this.data.length - this.offset;
            int sent = connection.sendStreamBytes(channel, this.state.streamId, this.data, this.offset, this.data.length - this.offset, this.fin, retry);
            if (sent >= 0) {
                this.offset += sent;
            }
            return sent;
        }
    }

    /** Returns committed STREAM bytes, FLOW_BLOCKED for exhausted credit, or -1 for deferred UDP output. */
    int sendStreamBytes(NetChannel channel, long streamId, byte[] data, int start, int remaining, boolean fin) throws Exception {
        return sendStreamBytes(channel, streamId, data, start, remaining, fin, null);
    }

    int sendStreamBytes(NetChannel channel, long streamId, byte[] data, int start, int remaining, boolean fin, PacingRetry retry) throws Exception {
        int sent;
        int length;
        Exception failure = null;
        synchronized (this) {
            QuicStreamState stream = this.streamStates.get(streamId);
            if (this.earlyOutput.blocksWrite(stream, data)) {
                return -1;
            }
            if (!isOpen() || stream == null) {
                throw new SoCloseException("QUIC stream is closed");
            }
            if (this.handshake.isSslEnabled() && isReceiveOnlyStream(streamId)) {
                throw new SoCloseException("QUIC stream has no send direction");
            }
            if (stream.sendReset || stream.idleExpired || stream.finSent && this.handshake.isSslEnabled()) {
                throw new SoCloseException("QUIC stream send direction is finished");
            }
            long offset = stream.getSendOffset();
            long allowance = QuicDataFrames.STREAM_CHUNK_SIZE;
            long flowAllowance = Long.MAX_VALUE;
            if (retry != null) {
                retry.delayNanos = 0;
            }
            if (this.handshake.isSslEnabled()) {
                flowAllowance = this.credit.sendAllowance(stream, offset);
                allowance = Math.min(allowance, flowAllowance);
            }
            if (remaining > 0 && flowAllowance > 0 && !streamHasPriorityTurn(streamId)) {
                return -1;
            }
            length = (int) Math.min(remaining, Math.max(0, allowance));
            try {
                if (remaining > 0 && length == 0) {
                    sent = this.blockedWriters.sendBlockedSignals(stream, offset);
                    length = FLOW_BLOCKED;
                } else {
                    byte[] frame = QuicDataFrames.encodeStream(streamId, offset, data, start, length, fin && length == remaining);
                    sent = sendFrameLocked(frame);
                    if (sent > 0) {
                        stream.lastActivityNanos = System.nanoTime();
                        stream.addSendOffset(length);
                        this.credit.sent(length);
                        stream.finSent = fin && length == remaining;
                        if (length > 0) {
                            this.sendPriority.streamSent(streamId);
                        }
                    } else if (retry != null && packetSender.pacingDelayNanos() > 0) {
                        retry.delayNanos = packetSender.pacingDelayNanos();
                        this.sentPacketTracker.pacingLimitedWithDemand(Math.min(flowAllowance, retry.offeredBytes));
                    }
                }
            } catch (Exception e) {
                this.closed.set(true);
                sent = 0;
                failure = e;
            }
        }
        if (failure != null) {
            failOutput(failure);
            throw failure;
        }
        if (sent == 0) {
            return length == FLOW_BLOCKED ? FLOW_BLOCKED : -1;
        }
        channel.getMonitor().updateSndCounter(sent);
        startRecovery();
        return length;
    }

    Future<Void> awaitStreamCredit(long streamId) {
        return this.blockedWriters.awaitStreamCredit(streamId);
    }

    synchronized BasicFuture<Void> registerCreditWaiter(long streamId) {
        return this.blockedWriters.registerCreditWaiter(streamId);
    }

    void wakeClosedStreamWriter(long streamId) {
        this.blockedWriters.wakeClosedStreamWriter(streamId);
    }

    private void recordStreamOpened(byte[] payload) {
        if (!this.handshake.isSslEnabled() || payload.length == 0) {
            return;
        }
        int type = payload[0] & 255;
        if (QuicFrameType.isStream(type) || type == QuicFrameType.RESET_STREAM || type == QuicFrameType.STOP_SENDING || type == QuicFrameType.MAX_STREAM_DATA || type == QuicFrameType.STREAM_DATA_BLOCKED) {
            long streamId = QuicVarInt.decode(payload, 1)[0];
            if (this.clientMode == ((streamId & 1) == 0)) {
                this.streamNumbers.recordLocalOpen(streamId);
            }
        }
    }

    private synchronized boolean localStreamWasOpened(long streamId) {
        return this.streamNumbers.wasLocalOpened(streamId);
    }

    void acknowledgeStreamOutput(byte[] frame) {
        if (frame.length == 0) {
            return;
        }
        int type = frame[0] & 255;
        if (!QuicFrameType.isStream(type) && type != QuicFrameType.RESET_STREAM) {
            return;
        }
        long[] id = QuicVarInt.decode(frame, 1);
        QuicStreamState stream = this.streamStates.get(id[0]);
        if (stream == null || type != QuicFrameType.RESET_STREAM && stream.sendReset) {
            return;
        }
        stream.acknowledgeOutput(frame, type, 1 + (int) id[1]);
        retireTerminalStream(stream);
    }

    synchronized void finishReceiveDelivery(QuicStreamState state) {
        state.receiveDelivered = true;
        retireTerminalStream(state);
    }

    private void retireTerminalStream(QuicStreamState state) {
        if (!state.isTerminal(isReceiveOnlyStream(state.streamId))) {
            return;
        }
        if (this.streamIds.remove(state.streamId)) {
            this.retiredStreams.add(state.streamId, state.finalSize);
            this.streamStates.remove(state.streamId, state);
            QuicStreamChannel child = this.streamMap.remove(state.streamId);
            if (child != null) {
                submitChannelClose(child);
            }
        }
    }

    boolean obsoleteFrame(byte[] frame) {
        if (frame.length == 0) {
            return false;
        }
        int type = frame[0] & 255;
        if (type == QuicFrameType.RETIRE_CONNECTION_ID) {
            return !this.cidManager.isPendingRetirement(frame);
        }
        if (this.handshake.isSslEnabled()) {
            if (type == QuicFrameType.NEW_TOKEN) {
                return frame != this.currentAddressTokenFrame;
            }
            if (type == QuicFrameType.MAX_DATA) {
                return QuicVarInt.decode(frame, 1)[0] < this.credit.receiveLimit();
            }
            if (type == QuicFrameType.MAX_STREAMS_BIDI || type == QuicFrameType.MAX_STREAMS_UNI) {
                long advertised = this.streamLimits.advertisedCount(type == QuicFrameType.MAX_STREAMS_BIDI);
                return QuicVarInt.decode(frame, 1)[0] < advertised;
            }
        }
        if (type == QuicFrameType.STREAMS_BLOCKED_BIDI || type == QuicFrameType.STREAMS_BLOCKED_UNI) {
            long currentLimit = this.streamLimits.peerCount(type == QuicFrameType.STREAMS_BLOCKED_BIDI);
            return QuicVarInt.decode(frame, 1)[0] < currentLimit;
        }
        if (!QuicFrameType.isStream(type) && type != QuicFrameType.STOP_SENDING && type != QuicFrameType.MAX_STREAM_DATA && type != QuicFrameType.RESET_STREAM) {
            return false;
        }
        long[] streamId = QuicVarInt.decode(frame, 1);
        long id = streamId[0];
        if (this.retiredStreams.contains(id)) {
            return true;
        }
        QuicStreamState stream = this.streamStates.get(id);
        if (stream == null || type == QuicFrameType.RESET_STREAM) {
            return false;
        }
        if (type == QuicFrameType.MAX_STREAM_DATA) {
            return this.handshake.isSslEnabled() && (stream.receiveStopped || stream.finalSize >= 0 || QuicVarInt.decode(frame, 1 + (int) streamId[1])[0] < stream.receiveWindow.limit());
        }
        return type == QuicFrameType.STOP_SENDING ? stream.receiveFinished : stream.sendReset;
    }

    void stopStreamReceive(long streamId, long errorCode, BasicFuture<QuicChannel> future) {
        byte[] frame = new byte[1 + QuicVarInt.encodedLength(streamId) + QuicVarInt.encodedLength(errorCode)];
        frame[0] = QuicFrameType.STOP_SENDING;
        int pos = 1 + QuicVarInt.encodeTo(frame, 1, streamId);
        QuicVarInt.encodeTo(frame, pos, errorCode);

        boolean alreadyStopped = false;
        QuicStreamState releasedStream = null;
        if (this.handshake.isSslEnabled()) {
            synchronized (this) {
                QuicStreamState stream = this.streamStates.get(streamId);
                if (stream == null && !this.retiredStreams.contains(streamId) || ((streamId & 2) != 0 && !isReceiveOnlyStream(streamId))) {
                    throw new IllegalStateException("QUIC stream has no initialized receive direction");
                }
                alreadyStopped = stream == null || stream.receiveFinished || stream.receiveStopped;
                if (!alreadyStopped) {
                    stream.receiveStopped = true;
                    QuicStreamReassembler buffered = this.streamInput.get(streamId);
                    this.streamInput.unblock(streamId);
                    releaseDiscardedReceiveCredit(stream);
                    releasedStream = stream;
                    if (buffered != null) {
                        if (buffered.hasAllBytes()) {
                            this.streamInput.discard(streamId);
                            finishReceiveDelivery(stream);
                            alreadyStopped = true;
                        } else {
                            buffered.discardPayload();
                        }
                    }
                }
            }
        }
        if (releasedStream != null) {
            sendReceiveCredits(releasedStream);
        }
        if (alreadyStopped) {
            completeControl(future, null);
        } else {
            sendControlFrame(frame, future);
        }
    }

    boolean isReceiveOnlyStream(long streamId) {
        return (streamId & 2) != 0 && this.clientMode != ((streamId & 1) == 0);
    }

    Exception sendStreamFin(long id) {
        byte[] frame;
        synchronized (this) {
            QuicStreamState state = this.streamStates.get(id);
            if (this.earlyOutput.deferFin(state)) {
                return null;
            }
            if (this.retiredStreams.contains(id) || this.handshake.isSslEnabled() && isReceiveOnlyStream(id) || state != null && (state.sendReset || state.finSent)) {
                return null;
            }
            long offset = state == null ? 0 : state.getSendOffset();
            frame = QuicDataFrames.encodeStream(id, offset, new byte[0], 0, 0, true);
            if (state != null) {
                state.finSent = true;
            }
        }
        return sendControlFrame(frame, null, null, false);
    }

    void resetStreamSend(long streamId, long errorCode, long finalSize, BasicFuture<QuicChannel> future) {
        resetStreamSend(streamId, errorCode, finalSize, future, false);
    }

    private boolean resetStreamSend(long streamId, long errorCode, long finalSize, BasicFuture<QuicChannel> future, boolean useCommittedSize) {
        byte[] frame = null;
        synchronized (this) {
            QuicStreamState stream = this.streamStates.get(streamId);
            if (this.handshake.isSslEnabled()) {
                if (stream == null && useCommittedSize && this.retiredStreams.contains(streamId)) {
                    return false;
                }
                if (stream == null || isReceiveOnlyStream(streamId)) {
                    throw new IllegalStateException("QUIC stream has no initialized send direction");
                }
                long committed = stream.getSendOffset();
                if (!useCommittedSize && finalSize != committed) {
                    throw new IllegalArgumentException("RESET_STREAM final size must equal the committed offset " + committed);
                }
                finalSize = committed;
            }
            if (stream == null || !stream.sendReset && !stream.isSendComplete()) {
                frame = new byte[1 + QuicVarInt.encodedLength(streamId) + QuicVarInt.encodedLength(errorCode) + QuicVarInt.encodedLength(finalSize)];
                frame[0] = QuicFrameType.RESET_STREAM;
                int pos = 1 + QuicVarInt.encodeTo(frame, 1, streamId);
                pos += QuicVarInt.encodeTo(frame, pos, errorCode);
                QuicVarInt.encodeTo(frame, pos, finalSize);
                if (stream != null && this.handshake.isSslEnabled()) {
                    stream.sendReset = true;
                    this.recovery.discardObsolete();
                }
            }
        }
        if (frame == null) {
            completeControl(future, new IllegalStateException("QUIC stream send direction is already terminal"));
            return false;
        }
        wakeClosedStreamWriter(streamId);
        sendControlFrame(frame, future);
        return true;
    }

    private boolean respondToStopSending(long streamId, long errorCode) {
        boolean locallyInitiated = this.clientMode == ((streamId & 1) == 0);
        if ((!locallyInitiated && (streamId & 2) != 0) || (locallyInitiated && !this.streamStates.containsKey(streamId) && !localStreamWasOpened(streamId))) {
            closeWithError(QuicErrorCode.STREAM_STATE_ERROR, QuicFrameType.STOP_SENDING, "STOP_SENDING for a stream without a send direction", null);
            return false;
        }
        if (this.retiredStreams.contains(streamId)) {
            return false;
        }
        if (!this.streamStates.containsKey(streamId)) {
            try {
                ensureInboundStreamState(streamId, QuicFrameType.STOP_SENDING);
            } catch (Throwable failure) {
                return false;
            }
        }
        return resetStreamSend(streamId, errorCode, 0, null, true);
    }

    boolean isStreamFinSent(long streamId) {
        QuicStreamState state = this.streamStates.get(streamId);
        return state != null && state.finSent;
    }

    boolean isStreamSendResetOrRetired(long streamId) {
        // NetChannel can ask while holding the child monitor, so avoid acquiring the connection monitor.
        QuicStreamState state = this.streamStates.get(streamId);
        return state != null ? state.sendReset : this.retiredStreams.contains(streamId);
    }

    /** Queues a TLS post-handshake message as reliable 1-RTT CRYPTO frames. */
    void sendPostHandshakeCrypto(byte[] message) {
        this.postHandshakeCrypto.send(message, frame -> sendControlFrame(frame, null));
    }

    /**
     * Wraps the given frame into a 1-RTT Short Header packet, encrypts it with application keys
     * when TLS is enabled, and sends it over UDP.
     * The encoded array is retained for recovery; callers must not modify it after this call.
     */
    void sendControlFrame(byte[] payload, BasicFuture<QuicChannel> future) {
        sendControlFrame(payload, future, null, false);
    }

    void sendControlFrame(byte[] payload, BasicFuture<QuicChannel> future, QuicPeerPath path) {
        sendControlFrame(payload, future, path, false);
    }

    void sendPathValidationChallenge(byte[] payload, BasicFuture<QuicChannel> future, QuicPeerPath path) {
        sendControlFrame(payload, future, path, true);
    }

    private Exception sendControlFrame(byte[] payload, BasicFuture<QuicChannel> future, QuicPeerPath path, boolean managedChallenge) {
        Exception failure = null;
        boolean sent = false;
        boolean terminal = false;
        synchronized (this) {
            if (!isOpen() || !this.handshake.canUseApplicationData()) {
                failure = new SoCloseException("QUIC connection not established");
            } else if (managedChallenge && (!isLiveControlPath(path) || !(path == null ? this.paths.active() : path).budget.isCurrentChallenge(payload))) {
                // A newer migration can supersede a challenge before its sender acquires this lock.
                failure = new SoCloseException("QUIC path validation superseded");
            } else if (obsoleteFrame(payload)) {
                if (!QuicFrameType.isStream(payload[0] & 255)) {
                    sent = true;
                } else {
                    failure = new SoCloseException("QUIC stream send direction is reset");
                }
            } else {
                try {
                    boolean exempt = !QuicApplicationPacketSender.containsAckElicitingFrames(payload) && payload.length > 0 && payload[0] != QuicFrameType.PADDING;
                    boolean pathResponse = payload.length == 9 && payload[0] == QuicFrameType.PATH_RESPONSE;
                    if (this.pendingControls.isEmpty() || exempt || pathResponse) {
                        sent = sendFrameLocked(payload, false, path) > 0;
                    }
                    if (!sent && !this.pendingControls.offer(payload, future, path, managedChallenge)) {
                        // Resource exhaustion terminates explicitly; do not silently discard reliable control state.
                        sendFrameLocked(new byte[] { (byte) QuicFrameType.CONNECTION_CLOSE, (byte) QuicErrorCode.INTERNAL_ERROR, 0, 0 });
                        throw new IOException("QUIC pending control budget exhausted");
                    }
                } catch (Exception e) {
                    this.closed.set(true);
                    failure = e;
                    terminal = true;
                }
            }
        }
        if (terminal) {
            failOutput(failure);
        }
        if (sent || failure != null) {
            completeControl(future, failure);
        }
        if (failure == null) {
            startRecovery();
        }
        return failure;
    }

    void completeControl(BasicFuture<QuicChannel> future, Throwable failure) {
        if (future == null) {
            return;
        }
        try {
            if (failure == null) {
                future.completed(this.quicChannel);
            } else {
                future.failed(failure);
            }
        } catch (Throwable callbackFailure) {
            logger.error("QUIC control completion listener threw", callbackFailure);
        }
    }

    int sendDataFrame(byte[] payload, BasicFuture<QuicChannel> future) {
        return sendDataFrame(payload, future, null);
    }

    int sendDataFrame(byte[] payload, BasicFuture<QuicChannel> future, PacingRetry retry) {
        return sendDataFrame(payload, future, retry, 3);
    }

    int sendDataFrame(byte[] payload, BasicFuture<QuicChannel> future, PacingRetry retry, int priority) {
        int sent = 0;
        Exception failure = null;
        boolean terminal = false;
        boolean probingMtu = false;
        synchronized (this) {
            if (retry != null) {
                retry.delayNanos = 0;
            }
            if (this.closed.get()) {
                failure = new SoCloseException("Channel is closed");
            } else if (this.handshake == null || !this.handshake.canUseApplicationData()) {
                failure = new IllegalStateException("Handshake not yet established");
            } else if (QuicFrameType.isDatagram(payload[0]) && !datagramHasPriorityTurn(priority)) {
                failure = new IOException("QUIC DATAGRAM waiting for higher-priority stream");
            } else {
                try {
                    sent = sendFrameLocked(payload);
                    if (sent == 0) {
                        if (retry != null) {
                            retry.delayNanos = packetSender.pacingDelayNanos();
                        }
                        probingMtu = this.pathMtu != null && this.pathMtu.nextDelayMillis() != Long.MAX_VALUE;
                        failure = new IOException("QUIC output temporarily unavailable");
                    }
                } catch (QuicApplicationPacketSender.DatagramSizeException e) {
                    if (future == null) {
                        throw e;
                    }
                    failure = e;
                } catch (Exception e) {
                    this.closed.set(true);
                    failure = e;
                    terminal = true;
                }
            }
        }
        if (terminal) {
            failOutput(failure);
        }
        if (sent > 0 || probingMtu) {
            startRecovery();
        }
        if (future != null) {
            if (failure != null) {
                future.failed(failure);
            } else {
                future.completed(this.quicChannel);
            }
        }
        return sent;
    }

    static final class PacingRetry {
        long delayNanos;
        long offeredBytes;

        int retryNanos() {
            return (int) Math.min(Integer.MAX_VALUE, this.delayNanos);
        }
    }

    // Called with the connection monitor held; never invokes application callbacks.
    void sendPendingAckLocked() throws Exception {
        if (this.ackTracker.shouldSendAck()) {
            byte[] ack = this.ackTracker.encodeAckFrame(true);
            if (ack != null) {
                sendFrameLocked(ack, false, null, true);
            }
        }
    }

    int sendFrameLocked(byte[] payload) throws Exception {
        return sendFrameLocked(payload, false);
    }

    int sendFrameLocked(byte[] payload, boolean probe) throws Exception {
        return sendFrameLocked(payload, probe, null);
    }

    int sendFrameLocked(byte[] payload, boolean probe, QuicPeerPath path) throws Exception {
        return sendFrameLocked(payload, probe, path, false);
    }

    int sendFrameLocked(byte[] payload, boolean probe, QuicPeerPath path, boolean standaloneAck) throws Exception {
        return sendFrameLocked(payload, probe, path, standaloneAck, 0);
    }

    int sendFrameLocked(byte[] payload, boolean probe, QuicPeerPath path, boolean standaloneAck, int mtuProbeSize) throws Exception {
        QuicPeerPath sendingPath = path == null ? this.paths.active() : path;
        int sent = this.packetSender.send(payload, probe, this.paths.active(), sendingPath, standaloneAck, mtuProbeSize, paths.mtuUnusable(sendingPath), path != null && this.clientMigration.isClientMigrationProbe(path), path != null && path == this.clientMigration.preferredProbe());
        if (sent > 0) {
            recordReceiveCreditSent(payload);
            recordStreamOpened(payload);
            this.idleTimer.sent(QuicApplicationPacketSender.containsAckElicitingFrames(payload));
            this.lastActivityTime = System.currentTimeMillis();
        }
        return sent;
    }

    void markOutputClosed() {
        this.closed.set(true);
    }

    void failOutput(Exception failure) {
        logger.error("QUIC output failed: " + failure.getMessage(), failure);
        if (failure instanceof QuicException && ((QuicException) failure).getErrorCode() == QuicErrorCode.AEAD_LIMIT_REACHED) {
            synchronized (this) {
                try {
                    sendFrameLocked(new byte[] { (byte) QuicFrameType.CONNECTION_CLOSE, (byte) QuicErrorCode.AEAD_LIMIT_REACHED, 0, 0 });
                } catch (Exception exhausted) {
                    // Integrity exhaustion forbids even CLOSE; confidentiality reserves one packet.
                    logger.debug("QUIC protection budget cannot send CONNECTION_CLOSE: " + exhausted.getMessage());
                }
            }
        }
        releaseRecovery(failure);
        QuicException qe = failure instanceof QuicException ? (QuicException) failure : new QuicException(QuicErrorCode.INTERNAL_ERROR, "QUIC output failed: " + failure.getMessage(), failure);
        try {
            notifyAllChannelsException(qe);
        } finally {
            if (this.clientMode) {
                IOUtils.closeQuietly(this.ownerUdp);
            }
            closeAllStreams();
        }
    }

    /**
     * Sends a PING frame and returns a future that completes with the RTT in milliseconds;
     * timeoutMs=0 means wait indefinitely.
     */
    Future<Long> sendPingRtt(long timeoutMs) {
        BasicFuture<Long> future = new BasicFuture<>();
        Exception failure = null;
        boolean terminal = false;
        synchronized (this) {
            if (this.closed.get() || !this.handshake.canUseApplicationData()) {
                failure = new IllegalStateException("Connection not established");
            } else if (this.pings.count() >= MAX_PENDING_PINGS) {
                failure = new IOException("QUIC pending PING budget exhausted");
            } else {
                try {
                    PendingPing ping = new PendingPing(future, System.nanoTime(), timeoutMs);
                    int sent = sendFrameLocked(QuicVarInt.encode(QuicFrameType.PING));
                    if (sent > 0) {
                        recordPingSent(ping);
                    } else if (packetSender.pacingDelayNanos() > 0 && this.pings.waitingCount() < MAX_PENDING_PINGS) {
                        this.pings.enqueue(ping);
                    } else {
                        failure = new IOException("Failed to send PING frame");
                    }
                } catch (Exception e) {
                    this.closed.set(true);
                    failure = e;
                    terminal = true;
                }
            }
        }
        if (terminal) {
            failOutput(failure);
        }
        if (failure != null) {
            future.failed(failure);
        } else {
            startRecovery();
        }
        return future;
    }

    synchronized boolean requestKeyUpdate() throws IOException {
        if (this.closed.get()) {
            throw new IllegalStateException("The QUIC connection is closing");
        }
        return this.handshake.requestKeyUpdate();
    }

    void recordPingSent(PendingPing ping) {
        this.pings.recordSent(this.handshake.getLastSndAppPacketNumber(), ping);
    }

    /**
     * Parses already-decrypted 1-RTT payload frames and dispatches STREAM, DATAGRAM, and control
     * frames to their corresponding handlers.
     */
    void dispatchReceivedFrames(long packetNumber, byte[] payload) {
        dispatchReceivedFrames(packetNumber, payload, this.handshake.getLocalCid());
    }

    void dispatchReceivedFrames(long packetNumber, byte[] payload, byte[] destinationCid) {
        dispatchReceivedFrames(packetNumber, payload, destinationCid, null, System.nanoTime());
    }

    void dispatchReceivedFrames(long packetNumber, byte[] payload, byte[] destinationCid, QuicPeerPath path, long receivedAt) {
        dispatchReceivedFrames(packetNumber, payload, destinationCid, path, receivedAt, false);
    }

    void dispatchReceivedFrames(long packetNumber, byte[] payload, byte[] destinationCid, QuicPeerPath path, long receivedAt, boolean early) {
        if (this.closed.get()) {
            return;
        }

        if (payload.length == 0 && this.handshake.isSslEnabled()) {
            closeWithError(QuicErrorCode.PROTOCOL_VIOLATION, "QUIC packet contains no frames", null);
            return;
        }
        this.lastActivityTime = System.currentTimeMillis();

        this.frames.receive(packetNumber, payload, destinationCid, path, receivedAt, early);
    }

    boolean receiveResetStream(long streamId, long errorCode, long finalSize) {
        if (this.handshake.isSslEnabled() && !receiveResetFinalSize(streamId, finalSize)) {
            return isOpen();
        }
        QuicStreamChannel stream = this.streamMap.get(streamId);
        if (stream == null && this.handshake.isSslEnabled() && this.isStreamChannelMode()) {
            boolean deferred;
            synchronized (this.streamMap) {
                stream = this.streamMap.get(streamId);
                StreamCreation pending = this.streamCreations.get(streamId);
                deferred = stream == null && pending != null;
                if (deferred) {
                    pending.peerInputPending = true;
                    pending.pendingReset = new QuicStreamResetException(errorCode, streamId, finalSize);
                }
            }
            if (deferred) {
                return true;
            }
            if (stream == null) {
                stream = initializeRegisteredStream(this.streamStates.get(streamId));
                if (stream == null) {
                    return false;
                }
            }
        }
        if (this.context.getConfig().isPrintLog()) {
            logger.info("[QUIC] RESET_STREAM stream=" + streamId + " errorCode=" + errorCode);
        }
        QuicStreamResetException ex = new QuicStreamResetException(errorCode, streamId, finalSize);
        if (stream != null) {
            if (this.handshake.isSslEnabled()) {
                stream.markPeerInputReset();
            }
            this.context.notifyRcvChannelException(stream.getChannelId(), !this.handshake.isSslEnabled(), ex);
        } else if (this.isMessageMuxMode() && this.quicChannel != null) {
            this.context.notifyRcvChannelException(this.quicChannel.getChannelId(), false, ex);
        }
        if (this.handshake.isSslEnabled()) {
            QuicStreamState state = this.streamStates.get(streamId);
            if (state != null) {
                finishReceiveDelivery(state);
            }
        }
        return true;
    }

    boolean receiveStopSending(long streamId, long errorCode) {
        if (this.handshake.isSslEnabled() && !respondToStopSending(streamId, errorCode)) {
            return isOpen();
        }
        QuicStreamChannel stream = this.streamMap.get(streamId);
        if (this.context.getConfig().isPrintLog()) {
            logger.info("[QUIC] STOP_SENDING stream=" + streamId + " errorCode=" + errorCode);
        }
        QuicStopSendingException ex = new QuicStopSendingException(errorCode, streamId);
        if (stream == null && this.handshake.isSslEnabled() && this.isStreamChannelMode()) {
            QuicStreamState state = this.streamStates.get(streamId);
            if (state != null) {
                stream = initializeRegisteredStream(state, ex);
            }
        }
        if (stream != null) {
            this.context.notifySndChannelException(stream.getChannelId(), false, ex);
        } else if (this.isMessageMuxMode() && this.quicChannel != null) {
            this.context.notifySndChannelException(this.quicChannel.getChannelId(), false, ex);
        }
        return true;
    }

    void finishReceivedPacket(long packetNumber, boolean packetAckEliciting, long receivedAt) {
        Exception ackFailure = null;
        synchronized (this) {
            if (!isOpen()) {
                return;
            }

            this.ackTracker.onPacketReceived(packetNumber, packetAckEliciting, receivedAt);
            this.idleTimer.received();
            try {
                if (packetAckEliciting) {
                    sendPendingAckLocked();
                }
            } catch (Exception e) {
                this.closed.set(true);
                ackFailure = e;
            }
        }
        if (ackFailure != null) {
            failOutput(ackFailure);
            return;
        }

        startRecovery();

        long newMaxData;
        synchronized (this) {
            newMaxData = this.handshake.isSslEnabled() ? this.credit.nextLimit() : this.flowControl.shouldExpandConnectionWindow();
        }
        if (newMaxData > 0) {
            byte[] maxDataFrame = QuicFlowControl.buildMaxDataFrame(newMaxData);
            this.sendControlFrame(maxDataFrame, null);
        }

    }

    void sendInitialAddressToken() {
        sendAddressTokenForPath(this.paths.active());
    }

    private void sendAddressTokenForPath(QuicPeerPath path) {
        byte[] frame;
        synchronized (this) {
            if (this.forListen == null || !this.handshake.isSslEnabled() || isClosed() || this.paths.active() != path || !path.budget.isValidated()) {
                return;
            }
            try {
                frame = this.forListen.addressTokenFrame(path.address, this.handshake.getQuicVersion());
            } catch (java.security.GeneralSecurityException | IllegalStateException failure) {
                logger.debug("Unable to issue QUIC address token: " + failure.getMessage());
                return;
            }
            this.currentAddressTokenFrame = frame;
        }
        if (frame != null) {
            // The send and recovery paths suppress this frame if the active path changes.
            sendControlFrame(frame, null);
        }
    }

    void handlePathResponse(byte[] responseData) {
        QuicPeerPath validating;
        QuicPathValidator.ResponseResult response;
        boolean newlyValidated;
        synchronized (this) {
            QuicPeerPath previous = this.previousPathProbe;
            QuicPeerPath alternate = this.paths.alternate();
            validating = this.clientMigration.matchResponse(responseData);
            if (validating == null) {
                if (previous != null && previous.budget.matchesSentChallenge(responseData)) {
                    validating = previous;
                } else if (alternate != null && alternate.budget.matchesSentChallenge(responseData)) {
                    validating = alternate;
                } else {
                    validating = this.paths.active();
                }
            }
            boolean wasValidated = validating.budget.isValidated();
            boolean awaitingAddress = validating.budget.awaitingAddressValidation();
            response = validating.budget.preparePathResponse(responseData);
            if (response == null) {
                return;
            }
            newlyValidated = validating == this.paths.active() && !wasValidated && validating.budget.isValidated();
            if (validating == previous && !validating.budget.hasPendingChallenge()) {
                this.previousPathProbe = null;
            }
            if (validating == this.paths.active() && validating.resetOnAddressValidation && awaitingAddress && !validating.budget.awaitingAddressValidation()) {
                this.sentPacketTracker.resetPathEstimates();
                validating.resetOnAddressValidation = false;
            }
        }
        if (newlyValidated) {
            sendAddressTokenForPath(validating);
        }
        if (response.challenge != null) {
            sendPathValidationChallenge(response.challenge, null, validating);
        } else {
            try {
                response.complete();
            } catch (Throwable callbackFailure) {
                logger.error("QUIC path validation listener threw", callbackFailure);
            }
        }
    }

    boolean acceptStreamCreditControl(long streamId, int frameType) {
        boolean grantsCredit = frameType == QuicFrameType.MAX_STREAM_DATA;
        boolean local = this.clientMode == ((streamId & 1) == 0);
        boolean uni = (streamId & 2) != 0;
        boolean known = this.streamStates.containsKey(streamId) || this.retiredStreams.contains(streamId);
        if (uni && local != grantsCredit || local && !known && !localStreamWasOpened(streamId)) {
            closeWithError(QuicErrorCode.STREAM_STATE_ERROR, frameType, "Invalid stream direction or unopened local stream in flow control frame", null);
            return false;
        }
        if (!known) {
            try {
                ensureInboundStreamState(streamId, frameType);
            } catch (Throwable failure) {
                return false;
            }
        }
        return true;
    }

    private boolean checkRetiredFinalSize(long streamId, long end, boolean fin, int frameType) {
        if (matchesRetiredStreamFinalSize(streamId, end, fin)) {
            return true;
        }
        closeWithError(QuicErrorCode.FINAL_SIZE_ERROR, frameType, "Inconsistent final size for a retired stream", null);
        return false;
    }

    private boolean receiveResetFinalSize(long streamId, long finalSize) {
        boolean locallyInitiated = this.clientMode == ((streamId & 1) == 0);
        QuicStreamState state = this.streamStates.get(streamId);
        if (locallyInitiated && ((streamId & 2) != 0 || state == null && !localStreamWasOpened(streamId))) {
            closeWithError(QuicErrorCode.STREAM_STATE_ERROR, QuicFrameType.RESET_STREAM, "RESET_STREAM for a stream without a receive side", null);
            return false;
        }
        if (this.retiredStreams.contains(streamId)) {
            checkRetiredFinalSize(streamId, finalSize, true, QuicFrameType.RESET_STREAM);
            return false;
        }
        if (state == null) {
            try {
                state = ensureInboundStreamState(streamId, QuicFrameType.RESET_STREAM);
            } catch (Throwable failure) {
                return false;
            }
        }
        long error = accountStreamEnd(state, finalSize, true);
        if (error != 0) {
            closeWithError(error, QuicFrameType.RESET_STREAM, "Invalid RESET_STREAM final size", null);
            return false;
        }
        return settleReceiveDirection(state, finalSize);
    }

    // The abandoned bytes stay charged to the stream's fixed limit, but no longer occupy
    // the connection's receive window. Keep the release offset for a later FIN or RESET.
    private void releaseDiscardedReceiveCredit(QuicStreamState stream) {
        long length = stream.receivedEnd - stream.receiveWindow.released();
        releaseReceiveCredit(stream, length);
    }

    void releaseReceiveCredit(QuicStreamState stream, long length) {
        this.credit.release(stream, length);
    }

    synchronized boolean settleReceiveDirection(QuicStreamState stream, long finalSize) {
        if (stream.receiveFinished) {
            return false;
        }
        this.credit.finish(stream, finalSize);
        this.streamInput.discard(stream.streamId);
        this.streamInput.unblock(stream.streamId);
        return true;
    }

    // Guarded by the connection monitor, including commits of on-wire receive credit.
    private synchronized long accountStreamEnd(QuicStreamState stream, long end, boolean finalSize) {
        return this.credit.accountStreamEnd(stream, end, finalSize);
    }

    private void recordReceiveCreditSent(byte[] payload) {
        if (payload.length == 0) {
            return;
        }
        if (payload[0] == QuicFrameType.MAX_STREAMS_BIDI) {
            this.streamLimits.advertised(true, QuicVarInt.decode(payload, 1)[0]);
        } else if (payload[0] == QuicFrameType.MAX_STREAMS_UNI) {
            this.streamLimits.advertised(false, QuicVarInt.decode(payload, 1)[0]);
        } else if (!this.handshake.isSslEnabled()) {
        } else if (payload[0] == QuicFrameType.MAX_DATA) {
            this.credit.advertised(QuicVarInt.decode(payload, 1)[0]);
        } else if (payload[0] == QuicFrameType.MAX_STREAM_DATA) {
            long[] id = QuicVarInt.decode(payload, 1);
            QuicStreamState stream = this.streamStates.get(id[0]);
            if (stream != null) {
                long limit = QuicVarInt.decode(payload, 1 + (int) id[1])[0];
                stream.receiveWindow.advertised(limit);
            }
        }
    }

    /**
     * Parses a STREAM frame, auto-creates peer-initiated streams when necessary, and delivers the
     * data to the protocol pipeline; returns -1 on error.
     */
    int handleStreamFrame(byte[] data, int pos, int frameType, boolean early) {
        QuicStreamFrame header;
        try {
            header = QuicDataFrames.decodeStream(data, pos, frameType);
        } catch (QuicException failure) {
            closeWithError(failure.getErrorCode(), frameType, failure.getMessage(), null);
            return -1;
        }
        long streamId = header.streamId();
        long offset = header.offset();
        pos = header.dataStart();
        int dataLength = header.dataLength();
        boolean fin = header.fin();

        // ── Uni-stream send-rights check ──────────────────────────────────────────
        // RFC 9000 §3.4: only the stream initiator may send data on a uni stream.
        // Receiving a STREAM frame for a locally-initiated uni stream from the peer
        // is a STREAM_STATE_ERROR (RFC 9000 §19.8).
        if ((streamId & 0x02) != 0) { // uni stream: bit 1 is set
            boolean clientInitiated = (streamId & 0x01) == 0;
            boolean locallyInitiated = (this.clientMode == clientInitiated);
            if (locallyInitiated) {
                String msg = "Received STREAM frame on locally-initiated uni stream " + streamId;
                logger.error(msg);
                if (!this.handshake.isSslEnabled()) {
                    notifyAllChannelsException(new QuicException(QuicErrorCode.STREAM_STATE_ERROR, msg));
                }
                this.closeWithError(QuicErrorCode.STREAM_STATE_ERROR, frameType, msg, null);
                return -1;
            }
        }

        if (this.retiredStreams.contains(streamId)) {
            return checkRetiredFinalSize(streamId, offset + dataLength, fin, frameType) ? pos + dataLength : -1;
        }

        // ── Find or auto-create stream ──────────────────────────────────
        QuicStreamChannel stream = this.streamMap.get(streamId);
        QuicStreamState streamState = this.streamStates.get(streamId);
        boolean firstStreamFrame = stream == null && streamState == null;
        if (firstStreamFrame) {
            boolean clientInitiated = (streamId & 0x01) == 0;
            boolean locallyInitiated = (this.clientMode == clientInitiated);
            if (!locallyInitiated || this.handshake.isSslEnabled() && localStreamWasOpened(streamId)) {
                try {
                    if (!this.handshake.isSslEnabled() && this.isStreamChannelMode()) {
                        Future<QuicStreamChannel> f = newStreamChannel(streamId, frameType, null);
                        stream = f.getResult();
                        if (stream == null) {
                            logger.error("Failed to auto-create stream " + streamId + ": " + (f.getCause() != null ? f.getCause().getMessage() : "unknown"));
                            return pos + dataLength;
                        }

                        streamState = this.streamStates.get(streamId);
                    } else {
                        streamState = this.ensureInboundStreamState(streamId, frameType);
                    }
                } catch (Throwable e) {
                    logger.error("Failed to register stream state " + streamId + ": " + e.getMessage(), e);
                    return pos + dataLength;
                }
            } else {
                // Locally-initiated stream not in map — RFC 9000 §19.8: an endpoint MUST
                // terminate the connection with STREAM_STATE_ERROR if it receives a STREAM
                // frame for a locally initiated stream that has not yet been created.
                String msg = "Received STREAM frame for unknown local stream " + streamId;
                logger.error(msg);
                if (!this.handshake.isSslEnabled()) {
                    notifyAllChannelsException(new QuicException(QuicErrorCode.STREAM_STATE_ERROR, msg));
                }
                this.closeWithError(QuicErrorCode.STREAM_STATE_ERROR, frameType, msg, null);
                return -1; // stop processing
            }
        }

        // ── Flow control validation ────────────────────────────────────
        if (this.handshake.isSslEnabled()) {
            long error = accountStreamEnd(streamState, offset + dataLength, fin);
            if (error != 0) {
                closeWithError(error, frameType, "Invalid STREAM receive offset or final size", null);
                return -1;
            }
            if (streamState.receiveFinished || streamState.receiveDelivered) {
                return pos + dataLength;
            }
        } else if (dataLength > 0) {
            // Connection-level flow control
            if (!this.flowControl.onConnectionDataReceived(dataLength)) {
                String fcMsg = "Connection-level flow control exceeded";
                logger.error(fcMsg);
                QuicException fcEx = new QuicException(QuicErrorCode.FLOW_CONTROL_ERROR, fcMsg);
                notifyAllChannelsException(fcEx);
                this.closeWithError(QuicErrorCode.FLOW_CONTROL_ERROR, fcMsg, null);
                return -1;
            }

            // Stream-level flow control
            long streamMaxData = stream != null ? stream.getMaxDataSize() : streamState.getMaxDataSize();
            if (!this.flowControl.validateStreamData(offset, dataLength, streamMaxData)) {
                String fcMsg = "Stream-level flow control exceeded on stream " + streamId;
                logger.error(fcMsg);
                QuicException fcEx = new QuicException(QuicErrorCode.FLOW_CONTROL_ERROR, fcMsg);
                notifyAllChannelsException(fcEx);
                this.closeWithError(QuicErrorCode.FLOW_CONTROL_ERROR, fcMsg, null);
                return -1;
            }
        }

        // A flow-control or STOP_SENDING frame can establish state before the first STREAM.
        if (stream == null && this.isStreamChannelMode() && (firstStreamFrame || dataLength > 0 || fin)) {
            stream = initializeRegisteredStream(streamState);
            if (stream == null) {
                boolean initializing;
                synchronized (this.streamMap) {
                    stream = this.streamMap.get(streamId);
                    StreamCreation pending = this.streamCreations.get(streamId);
                    initializing = stream == null && pending != null;
                    if (initializing) {
                        pending.peerInputPending = true;
                    }
                }
                if (stream == null && !initializing) {
                    if (!this.closed.get()) {
                        closeWithError(QuicErrorCode.INTERNAL_ERROR, "Stream initialization failed while receiving data", null);
                    }
                    return -1;
                }
            }
        }

        // ── Reassembly and delivery (always via reassembler for correct multi-message support) ───
        if (dataLength > 0 || fin) {
            // Always use reassembler so that subsequent messages (offset > 0) are correctly
            // sequenced with the first message (offset == 0). Direct delivery for offset==0
            // would bypass the reassembler and cause subsequent messages to be dropped because
            // the reassembler would still expect offset 0 when processing msg2, msg3, etc.
            QuicStreamReassembler reassembler;
            boolean fragmentAccepted;
            synchronized (this) {
                if (this.closed.get() || streamState.receiveFinished || streamState.receiveDelivered) {
                    return pos + dataLength;
                }
                reassembler = this.streamInput.forStream(streamId);
                if (streamState.receiveStopped) {
                    reassembler.discardPayload();
                    fragmentAccepted = reassembler.addFragment(offset, data, pos, dataLength, fin, streamState.receiveWindow.limit(), early);
                    if (fragmentAccepted) {
                        releaseDiscardedReceiveCredit(streamState);
                        if (reassembler.hasAllBytes()) {
                            settleReceiveDirection(streamState, streamState.finalSize);
                            finishReceiveDelivery(streamState);
                        }
                        return pos + dataLength;
                    }
                } else {
                    streamState.lastActivityNanos = System.nanoTime();
                    long budget = this.handshake.isSslEnabled() ? streamState.receiveWindow.limit() - streamState.receiveWindow.released() : QuicStreamReassembler.PRIVATE_BUFFER_LIMIT;
                    fragmentAccepted = reassembler.addFragment(offset, data, pos, dataLength, fin, budget, early);
                }
            }
            if (!fragmentAccepted) {
                closeWithError(QuicErrorCode.INTERNAL_ERROR, "STREAM reassembly buffer exhausted", null);
                return -1;
            }
            if (stream == null && this.isStreamChannelMode()) {
                stream = this.streamMap.get(streamId);
            }
            if (stream != null || this.isMessageMuxMode()) {
                if (this.isMessageMuxMode() && this.streamInput.deferBehindBlockedStreams(streamId)) {
                    if (!this.quicChannel.isReadBackpressured()) {
                        resumePendingReads();
                    }
                } else {
                    this.streamInput.deliver(streamId, streamState, reassembler, stream);
                }
            }
        }
        pos += dataLength;

        long newStreamMax;
        if (this.handshake.isSslEnabled()) {
            synchronized (this) {
                newStreamMax = streamState.finalSize >= 0 ? -1 : streamState.receiveWindow.nextLimit();
            }
        } else {
            long currentStreamMax = stream != null ? stream.getMaxDataSize() : streamState.getMaxDataSize();
            newStreamMax = this.flowControl.shouldExpandStreamWindow(offset + dataLength, currentStreamMax);
        }
        if (newStreamMax > 0) {
            byte[] maxStreamDataFrame = QuicFlowControl.buildMaxStreamDataFrame(streamId, newStreamMax);
            this.sendControlFrame(maxStreamDataFrame, null);
            if (stream != null) {
                stream.updateMaxDataSize(newStreamMax);
            }
            if (streamState != null) {
                streamState.updateMaxDataSize(newStreamMax);
            }
        }

        return pos;
    }

    void resumePendingReads() {
        this.streamInput.resumePendingReads();
    }

    QuicChannel applicationChannel() {
        return this.quicChannel;
    }

    QuicStreamState streamState(long streamId) {
        return this.streamStates.get(streamId);
    }

    void sendReceiveCredits(QuicStreamState state) {
        if (!this.handshake.isSslEnabled()) {
            return;
        }
        long streamLimit;
        long connectionLimit;
        synchronized (this) {
            streamLimit = state.receiveStopped || state.finalSize >= 0 ? -1 : state.receiveWindow.nextLimit();
            connectionLimit = this.credit.nextLimit();
        }
        if (streamLimit > 0) {
            this.sendControlFrame(QuicFlowControl.buildMaxStreamDataFrame(state.streamId, streamLimit), null);
        }
        if (connectionLimit > 0) {
            this.sendControlFrame(QuicFlowControl.buildMaxDataFrame(connectionLimit), null);
        }
    }

    /**
     * Propagates a QUIC exception as a receive-side error to all open child channel pipelines,
     * including stream and datagram channels, so the application can observe it.
     */
    void notifyAllChannelsException(SoException ex) {
        if (this.quicChannel != null) {
            this.context.notifyRcvChannelException(this.quicChannel, ex);
        }
        for (QuicStreamChannel stream : this.streamMap.values()) {
            this.context.notifyRcvChannelException(stream, ex);
        }
        QuicDatagramChannel datagram = this.datagrams.getChannel();
        if (datagram != null) {
            this.context.notifyRcvChannelException(datagram, ex);
        }
    }

    private void armStreamIdle() {
        long timeout = this.quicSoConfig.getStreamIdleTimeoutMs();
        if (timeout > 0) {
            scheduleIdle(timeout);
        }
    }

    static long streamIdleDelay(long timeout, long activityNanos, long nowNanos) {
        if (timeout <= 0) {
            return Long.MAX_VALUE;
        }
        long elapsed = TimeUnit.NANOSECONDS.toMillis(Math.max(0, nowNanos - activityNanos));
        return Math.max(0, timeout - elapsed);
    }

    /** Application stream policy runs on the connection timer, including when its peer is silent. */
    private long checkStreamIdleTimeouts() {
        long timeout = this.quicSoConfig.getStreamIdleTimeoutMs();
        long next = Long.MAX_VALUE;
        if (timeout <= 0 || !isOpen()) {
            return next;
        }
        long now = System.nanoTime();
        for (QuicStreamState state : this.streamStates.values()) {
            long id = state.streamId;
            QuicStreamChannel child = this.streamMap.get(id);
            if (child == null ? !isMessageMuxMode() || !this.handshake.isSslEnabled() : child.isClose()) {
                continue;
            }
            synchronized (this) {
                if (!isOpen() || state.idleExpired || this.streamStates.get(id) != state) {
                    continue;
                }
                long delay = streamIdleDelay(timeout, state.lastActivityNanos, now);
                if (delay > 0) {
                    next = Math.min(next, delay);
                    continue;
                }
                state.idleExpired = true;
            }

            if (this.handshake.isSslEnabled()) {
                try {
                    if (!isReceiveOnlyStream(id)) {
                        resetStreamSend(id, 0, 0, null, true);
                    }
                    if ((id & 2) == 0 || isReceiveOnlyStream(id)) {
                        stopStreamReceive(id, 0, null);
                    }
                } catch (IllegalStateException failure) {
                    if (!isOpen()) {
                        return Long.MAX_VALUE;
                    }
                    throw failure;
                }
            }
            QuicIdleTimeoutException failure = new QuicIdleTimeoutException("Stream " + id + " idle for " + timeout + "ms", false);
            this.context.notifyRcvChannelException(child == null ? this.quicChannel.getChannelId() : child.getChannelId(), child != null, failure);
        }
        return next;
    }

    void offerLocalConnectionId() {
        byte[] newCidFrame = this.cidManager.issueNewConnectionId();
        if (newCidFrame != null) {
            sendControlFrame(newCidFrame, null);
        }
    }

    synchronized void setClientBootstrap(QuicAsyncClientChannel bootstrap) {
        this.clientMigration.setClientBootstrap(bootstrap);
    }

    void retryPathChallenge(QuicPeerPath path, long nowNanos) {
        byte[] retry = path.budget.prepareProbeRetry(nowNanos);
        if (retry != null) {
            sendPathValidationChallenge(retry, null, path);
        }
        path.budget.checkTimeouts(nowNanos);
    }

    boolean isLiveControlPath(QuicPeerPath path) {
        return path == null || path == this.paths.active() || this.clientMigration.isClientMigrationProbe(path) || path == this.clientMigration.preferredProbe() || path == this.previousPathProbe || path == this.paths.alternate() || path == this.paths.fallback();
    }

    List<byte[]> retireUnusedPathCids() {
        return this.cidManager.retireUnusedPathCidsWithLocal((socket, local, address) -> this.paths.active().matches(socket, local, address) || this.paths.fallback() != null && this.paths.fallback().matches(socket, local, address) || !this.clientMode && this.previousPathProbe != null && this.previousPathProbe.matches(socket, local, address) || !this.clientMode && this.paths.alternate() != null && this.paths.alternate().matches(socket, local, address));
    }

    Future<Long> migrate() {
        return this.clientMigration.migrate();
    }

    private static class CloseQuicChannelTask extends DefaultSoTask {
        private final NetChannel channel;

        public CloseQuicChannelTask(NetChannel channel) {
            this.channel = channel;
        }

        @Override
        protected void doWork(int retryCnt) {
            try {
                this.channel.closeNow();
            } catch (Exception e) {
                logger.error("Failed to close datagram channel: " + e.getMessage());
            }
            finishTask();
        }
    }
}
