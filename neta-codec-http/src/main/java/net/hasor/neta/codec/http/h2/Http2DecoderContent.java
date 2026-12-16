/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.*;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SimpleTask;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoPartitionControl;
import net.hasor.neta.codec.http.*;

/**
 * Connection-level state container shared by the HTTP/2 message layer.
 * <p>
 * Operations are divided into four categories:
 * <ul>
 *   <li><b>init</b>: the constructor and configuration injected once by the duplex entry.</li>
 *   <li><b>append</b>: called only by {@link Http2ObjectDecoder} to extend state as frames arrive.</li>
 *   <li><b>poll</b>: called during the SND cycle by the message duplexer or a higher-level HTTP adapter to extract queued control frames.</li>
 *   <li><b>release</b>: called when the connection closes to release resources.</li>
 * </ul>
 * All fields are private, and callers must not access internal collections or child objects directly.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-28
 */
class Http2DecoderContent {
    private enum SettingsPhase {
        UNSENT,
        AWAITING_ACK,
        ACKNOWLEDGED
    }

    private enum InputPhase {
        OPEN,
        DRAINING,
        ENDED
    }

    private static final int                                                            MAX_RESERVED_PUSH_STREAMS  = 1024;
    private static final int                                                            MAX_RESET_PUSH_PARENTS     = 4096;
    private static final int                                                            MAX_PENDING_CONTROLS       = 1024;
    private static final long                                                           MAX_PENDING_CONTROL_WEIGHT = 1024 * 1024;
    private              int                                                            pendingControlCount;
    private              long                                                           pendingControlWeight;
    private              boolean                                                        controlOverflow;
    private final        Queue<Long>                                                    responseStreamIdQueue      = new ArrayDeque<>();
    private final        Queue<byte[]>                                                  pendingPingAcks            = new LinkedList<>();
    private final        Queue<PendingWindowUpdate>                                     pendingWindowUpdates       = new LinkedList<>();
    private final        Map<Long, Http2Stream>                                         streams                    = new HashMap<>();
    private              Set<Long>                                                      resetPushParents;
    private final        Map<ProtoPartitionControl, Http2ObjectStreamManager.Lifecycle> partitionLifecycles        = new IdentityHashMap<>();
    private              Object                                                         partitionEvent;
    private final        HpackDecoder                                                   hpackDecoder;
    private final        Http2Settings                                                  localSettings;
    private final        Http2Settings                                                  remoteSettings             = new Http2Settings();
    private final        boolean                                                        serverMode;
    private final        BasicFuture<Void>                                              peerSettings               = new BasicFuture<>();
    private              boolean                                                        prefaceReceived;
    private              int                                                            pendingSettingsAcks;
    private              long                                                           pendingHeaderTableSize     = Long.MAX_VALUE;
    private              SettingsPhase                                                  settingsPhase              = SettingsPhase.UNSENT;
    /** RFC 9113 Section 6.5.3: an unacknowledged SETTINGS frame must time out, see checkSettingsTimeout. */
    private              long                                                           localSettingsSentAtNanos;
    /** RFC 9113 Section 6.5.3 enforcement window for a SETTINGS acknowledgement. */
    static final         long                                                           SETTINGS_ACK_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(15);
    private              long                                                           openHeaderBlockStreamId    = -1;
    private              long                                                           openPromisedStreamId       = -1;
    private              ByteBuf                                                        openHeaderBlock;
    private              boolean                                                        openHeaderEndStream;
    private              long                                                           openHeaderErrorCode        = -1;
    private              long                                                           lastEmittedStreamId        = 0;
    private              int                                                            sendWindow                 = 65535;
    private              long                                                           highestClientStreamId;
    private              long                                                           highestServerStreamId;
    private              long                                                           highestLocalOpenedStreamId;
    private              long                                                           highestRemoteOpenedStreamId;
    private              boolean                                                        remoteGoaway;
    private              boolean                                                        localGoaway;
    private              long                                                           remoteLastStreamId         = 0x7fffffffL;
    private              long                                                           localLastStreamId          = 0x7fffffffL;
    private              int                                                            receiveWindow              = 65535;
    private              int                                                            initialReceiveWindow       = 65535;
    private              int                                                            consumedConnectionBytes;
    private final        Deque<HttpObject>                                              pendingReceived            = new ArrayDeque<>();
    private              long                                                           pendingReceiveWeight;
    private              boolean                                                        receiveFailed;
    private              InputPhase                                                     inputPhase                 = InputPhase.OPEN;
    private final        ArrayDeque<Http2Stream>                                        pendingCreditStreams       = new ArrayDeque<>();
    private              boolean                                                        creditDeliveryPending;
    private              boolean                                                        creditDeliveryClosed;
    private              Http2Stream                                                    lastStream;

    /**
     * Creates the decoder-side connection state container.
     * @param serverMode whether the current endpoint runs in server mode; in server mode the preface starts as not received
     * @param localSettings the HTTP/2 settings advertised by the local endpoint; if {@code null}, an empty default configuration is used
     */
    public Http2DecoderContent(boolean serverMode, Http2Settings localSettings) {
        this.localSettings = localSettings != null ? new Http2Settings(localSettings) : new Http2Settings();
        this.serverMode = serverMode;
        this.hpackDecoder = new HpackDecoder(4096, normalizeHeaderListSize(this.localSettings.maxHeaderListSize()));
        this.prefaceReceived = !serverMode;
    }

    boolean isServer() {
        return this.serverMode;
    }

    boolean hasTrackedStreams() {
        return !this.streams.isEmpty();
    }

    Collection<Http2Stream> trackedStreams() {
        return this.streams.values();
    }

    boolean isTracked(Http2Stream stream) {
        return this.streams.get(stream.streamId()) == stream;
    }

    int pendingControls() {
        return this.pendingControlCount;
    }

    Set<Long> decodedMessageStreamIds() {
        if (this.pendingReceived.isEmpty()) {
            return Set.of();
        }

        Set<Long> streamIds = new HashSet<>();
        for (HttpObject message : this.pendingReceived) {
            streamIds.add(message.streamId());
        }
        return streamIds;
    }

    Http2ObjectStreamManager.Lifecycle registerPartitions(ProtoContext context, ProtoPartitionControl control, Http2ObjectPartitionPolicy policy) throws Throwable {
        Http2ObjectStreamManager.Lifecycle lifecycle = this.partitionLifecycles.get(control);
        boolean created = lifecycle == null;
        if (created) {
            lifecycle = new Http2ObjectStreamManager.Lifecycle(control, policy);
            this.partitionLifecycles.put(control, lifecycle);
        }
        lifecycle.register();

        try {
            // A lazily created default partition must observe the event that created it.
            if (created && this.partitionEvent != null) {
                lifecycle.onEvent(context, this.partitionEvent);
            }
            return lifecycle;
        } catch (Throwable error) {
            this.unregisterPartitions(control, lifecycle);
            throw error;
        }
    }

    void unregisterPartitions(ProtoPartitionControl control, Http2ObjectStreamManager.Lifecycle lifecycle) {
        if (lifecycle.unregister()) {
            this.partitionLifecycles.remove(control, lifecycle);
        }
    }

    <T> void publishEvent(ProtoContext context, Class<T> type, T event, boolean receive) throws Throwable {
        Object previousEvent = this.partitionEvent;
        this.partitionEvent = event;

        try {
            try {
                this.notifyPartitions(context, event);
            } finally {
                if (receive) {
                    context.fireEventRcv(type, event);
                } else {
                    context.fireEvent(type, event);
                }
            }
        } finally {
            this.partitionEvent = previousEvent;
        }
    }

    private void notifyPartitions(ProtoContext context, Object event) throws Throwable {
        if (this.partitionLifecycles.isEmpty() || !(event instanceof Http2StreamCloseEvent || event instanceof Http2ResetEvent || event instanceof Http2GoawayEvent)) {
            return;
        }

        // A callback can close a partition and unregister its last manager.
        Throwable failure = null;
        for (Http2ObjectStreamManager.Lifecycle lifecycle : new ArrayList<>(this.partitionLifecycles.values())) {
            try {
                lifecycle.onEvent(context, event);
            } catch (Throwable error) {
                if (failure == null) {
                    failure = error;
                } else if (failure != error) {
                    failure.addSuppressed(error);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Marks the connection preface as received.
     */
    public void markPrefaceReceived() {
        this.prefaceReceived = true;
    }

    /**
     * Returns the stream for the given stream ID, creating it if necessary.
     */
    public Http2Stream getOrCreateStream(long streamId) {
        Http2Stream stream = this.getStream(streamId);
        if (stream == null) {
            stream = new Http2Stream(streamId, this.remoteSettings.initialWindowSize(), this.initialReceiveWindow);
            this.streams.put(streamId, stream);
            this.lastStream = stream;
            if ((streamId & 1) == 0) {
                this.highestServerStreamId = Math.max(this.highestServerStreamId, streamId);
            } else {
                this.highestClientStreamId = Math.max(this.highestClientStreamId, streamId);
            }
        }
        return stream;
    }

    int reserveSendBytes(Http2Stream stream, int requested) {
        int allowed = Math.min(requested, Math.min(this.sendWindow, Math.max(0, stream.sendWindow())));
        this.sendWindow -= allowed;
        stream.sendWindow(stream.sendWindow() - allowed);
        return allowed;
    }

    void incrementSendWindow(long streamId, int increment) {
        if (streamId == 0) {
            if (increment == 0) {
                throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: WINDOW_UPDATE increment must be non-zero");
            }
            if ((long) this.sendWindow + increment > Integer.MAX_VALUE) {
                throw new HttpProtocolConnectionException(Http2ErrorCode.FLOW_CONTROL_ERROR, "HTTP/2: connection send window overflow");
            }

            this.sendWindow += increment;
            return;
        }

        Http2Stream stream = this.getStream(streamId);
        if (this.isIdleOnWire(streamId) || (stream != null && stream.state() == Http2StreamState.RESERVED_REMOTE)) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: WINDOW_UPDATE on an idle or remotely reserved stream");
        }
        if (stream == null || stream.state() == Http2StreamState.CLOSED) {
            return;
        }
        if (increment == 0) {
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: WINDOW_UPDATE increment must be non-zero");
        }
        if (!stream.canSendData()) {
            return;
        }
        if ((long) stream.sendWindow() + increment > Integer.MAX_VALUE) {
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.FLOW_CONTROL_ERROR, "HTTP/2: stream send window overflow");
        }

        stream.sendWindow(stream.sendWindow() + increment);
    }

    /**
     * Returns the stream for the given stream ID, or {@code null} if it does not exist.
     */
    public Http2Stream getStream(long streamId) {
        Http2Stream stream = this.lastStream;
        if (stream == null || stream.streamId() != streamId) {
            stream = this.streams.get(streamId);
            this.lastStream = stream;
        }
        return stream;
    }

    boolean isIdleStream(long streamId) {
        return !this.streams.containsKey(streamId) && streamId > ((streamId & 1) == 0 ? this.highestServerStreamId : this.highestClientStreamId);
    }

    boolean isIdleOnWire(long streamId) {
        Http2Stream stream = this.getStream(streamId);
        if (stream != null && stream.state() != Http2StreamState.IDLE) {
            return false;
        }

        return streamId > (this.isLocalStream(streamId) ? this.highestLocalOpenedStreamId : this.highestRemoteOpenedStreamId);
    }

    long receiveHeaders(long streamId) {
        if (this.discardAfterSentGoaway(streamId)) {
            this.recordRemoteStreamOpened(streamId);
            return -1;
        }

        Http2Stream stream = this.getStream(streamId);
        if (stream == null || stream.state() == Http2StreamState.IDLE) {
            if (!this.isIdleOnWire(streamId)) {
                return -1;
            }
            if (!this.serverMode || this.isLocalStream(streamId)) {
                throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: HEADERS cannot open this stream");
            }

            this.recordRemoteStreamOpened(streamId);
            if (!this.hasRemoteStreamCapacity()) {
                return Http2ErrorCode.REFUSED_STREAM;
            }

            this.getOrCreateStream(streamId).state(Http2StreamState.OPEN);
            return -1;
        }

        switch (stream.state()) {
            case RESERVED_REMOTE:
                if (!this.hasRemoteStreamCapacity()) {
                    return Http2ErrorCode.REFUSED_STREAM;
                }
                stream.state(Http2StreamState.HALF_CLOSED_LOCAL);
                return -1;
            case RESERVED_LOCAL:
                throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: HEADERS on a locally reserved stream");
            case HALF_CLOSED_REMOTE:
                return Http2ErrorCode.STREAM_CLOSED;
            default:
                return -1;
        }
    }

    private boolean hasRemoteStreamCapacity() {
        long limit = this.localSettings.maxConcurrentStreams();
        if (limit > this.streams.size()) {
            return true;
        }

        long active = 0;
        for (Http2Stream stream : this.streams.values()) {
            Http2StreamState state = stream.state();
            boolean peerInitiated = !this.isLocalStream(stream.streamId());
            if (peerInitiated && (state == Http2StreamState.OPEN || state == Http2StreamState.HALF_CLOSED_LOCAL || state == Http2StreamState.HALF_CLOSED_REMOTE)) {
                active++;
            }
        }

        return active < limit;
    }

    // h2c has already consumed the HTTP/1 request on stream 1.
    void openH2cUpgradeStream(long streamId) {
        if (streamId != 1) {
            throw new HttpProtocolStateException("HTTP/2: the h2c upgrade request must use stream 1");
        }

        Http2Stream stream = this.getOrCreateStream(streamId);
        if (stream.state() != Http2StreamState.IDLE) {
            throw new HttpProtocolStateException("HTTP/2: the h2c upgrade stream is already open");
        }

        if (this.serverMode) {
            stream.state(Http2StreamState.HALF_CLOSED_REMOTE);
            this.recordRemoteStreamOpened(streamId);
            this.offerResponseStreamId(streamId);
        } else {
            stream.state(Http2StreamState.HALF_CLOSED_LOCAL);
            this.recordLocalStreamOpened(streamId);
        }
    }

    void finishH2cUpgradeDelivery() {
        this.setLastEmittedStreamId(1);
        Http2Stream stream = this.getStream(1);
        if (this.serverMode && stream != null) {
            stream.finishUpgradeDelivery();
            this.retireCompletedStream(stream);
        }
    }

    void recordRemoteStreamOpened(long streamId) {
        this.highestRemoteOpenedStreamId = Math.max(this.highestRemoteOpenedStreamId, streamId);
        if ((streamId & 1) == 0) {
            this.highestServerStreamId = Math.max(this.highestServerStreamId, streamId);
        } else {
            this.highestClientStreamId = Math.max(this.highestClientStreamId, streamId);
        }
    }

    boolean canStartRequest(Http2Stream stream) {
        long streamId = stream.streamId();
        if ((streamId & 1) == 0) {
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: client request stream id must be odd");
        }
        if (this.remoteGoaway) {
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.REFUSED_STREAM, "HTTP/2: cannot start a stream after GOAWAY");
        }
        if (streamId <= this.highestLocalOpenedStreamId) {
            throw new HttpProtocolStreamException(streamId, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: outgoing stream id was already skipped");
        }

        return this.hasLocalStreamCapacity();
    }

    boolean hasLocalStreamCapacity() {
        long limit = this.remoteSettings.maxConcurrentStreams();
        if (limit >= this.streams.size()) {
            return true;
        }

        long active = 0;
        for (Http2Stream existing : this.streams.values()) {
            Http2StreamState state = existing.state();
            boolean locallyInitiated = this.isLocalStream(existing.streamId());
            if (locallyInitiated && (state == Http2StreamState.OPEN || state == Http2StreamState.HALF_CLOSED_LOCAL || state == Http2StreamState.HALF_CLOSED_REMOTE)) {
                active++;
            }
        }

        return active < limit;
    }

    boolean hasPushReservationCapacity() {
        if (this.streams.size() < MAX_RESERVED_PUSH_STREAMS) {
            return true;
        }

        int reserved = 0;
        for (Http2Stream stream : this.streams.values()) {
            Http2StreamState state = stream.state();
            // Include promises queued locally but not yet visible on the wire.
            if ((stream.streamId() & 1) == 0 && (state == Http2StreamState.IDLE || state == Http2StreamState.RESERVED_LOCAL || state == Http2StreamState.RESERVED_REMOTE)) {
                if (++reserved >= MAX_RESERVED_PUSH_STREAMS) {
                    return false;
                }
            }
        }

        return true;
    }

    boolean canSendPushPromise(long parentId) {
        Http2Stream parent = this.streams.get(parentId);
        if (!this.serverMode || this.remoteGoaway || !this.remotePushEnabled()) {
            return false;
        }

        // Only an active peer request outside a tunnel can parent a push.
        boolean eligibleParent = (parentId & 1) != 0 && parent != null && !parent.isTunnelEstablished();
        return eligibleParent && (parent.state() == Http2StreamState.OPEN || parent.state() == Http2StreamState.HALF_CLOSED_REMOTE);
    }

    void recordLocalStreamOpened(long streamId) {
        if (this.isLocalStream(streamId)) {
            this.highestLocalOpenedStreamId = Math.max(this.highestLocalOpenedStreamId, streamId);
        }
    }

    long lastLocalOpenedStreamId() {
        return this.highestLocalOpenedStreamId;
    }

    List<Long> receiveGoaway(long lastStreamId) {
        if (lastStreamId > this.remoteLastStreamId) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: GOAWAY last stream id increased");
        }

        this.remoteGoaway = true;
        this.remoteLastStreamId = lastStreamId;

        List<Long> refused = new ArrayList<>();
        for (Http2Stream stream : this.streams.values()) {
            if (this.isLocalStream(stream.streamId()) && stream.state() != Http2StreamState.CLOSED && (stream.streamId() > lastStreamId || stream.state() == Http2StreamState.IDLE)) {
                refused.add(stream.streamId());
            }
        }

        return refused;
    }

    void recordSentGoaway(long lastStreamId) {
        if (lastStreamId < this.lastEmittedStreamId || lastStreamId < 0 || lastStreamId > this.localLastStreamId) {
            throw new HttpProtocolStateException("HTTP/2: GOAWAY must not increase its limit or exclude a published peer stream");
        }

        this.localGoaway = true;
        this.localLastStreamId = lastStreamId;

        List<Long> discarded = new ArrayList<>();
        for (Http2Stream stream : this.streams.values()) {
            if (this.discardAfterSentGoaway(stream.streamId())) {
                discarded.add(stream.streamId());
            }
        }
        for (long streamId : discarded) {
            this.closeStream(streamId);
            this.removeFromResponseQueue(streamId);
        }
    }

    boolean discardAfterSentGoaway(long streamId) {
        return streamId > 0 && !this.isLocalStream(streamId) && streamId > this.localLastStreamId;
    }

    long localLastStreamId() {
        return this.localLastStreamId;
    }

    boolean hasSentGoaway() {
        return this.localGoaway;
    }

    boolean isExcludedByGoaway(long streamId) {
        return streamId > 0 && streamId > (this.isLocalStream(streamId) ? this.remoteLastStreamId : this.localLastStreamId);
    }

    private boolean isLocalStream(long streamId) {
        return ((streamId & 1) == 0) == this.serverMode;
    }

    /**
     * Closes and releases the stream for the given stream ID.
     */
    public void closeStream(long streamId) {
        Http2Stream stream = this.streams.remove(streamId);
        if (this.lastStream == stream) {
            this.lastStream = null;
        }
        if (stream != null) {
            stream.state(Http2StreamState.CLOSED);
            stream.release();
        }

        Iterator<HttpObject> pending = this.pendingReceived.iterator();
        while (pending.hasNext()) {
            HttpObject message = pending.next();
            if (message.streamId() == streamId) {
                this.pendingReceiveWeight -= receiveWeight(message);
                pending.remove();
                message.release();
            }
        }
        // A reset does not end the connection's in-flight HPACK block.
        if (this.openHeaderBlockStreamId == streamId) {
            this.openHeaderErrorCode = -1;
        }
    }

    /**
     * Removes queued response stream-ID entries for the given stream from the FIFO queue.
     */
    public void removeFromResponseQueue(long streamId) {
        if (!this.responseStreamIdQueue.isEmpty()) {
            this.responseStreamIdQueue.removeIf(id -> id == streamId);
        }
    }

    void retireCompletedStream(Http2Stream stream) {
        // Published objects can still await partition admission or an aggregate's consumer.
        boolean streamStillActive = stream.state() != Http2StreamState.CLOSED || stream.hasOutbound();
        if (streamStillActive) {
            return;
        }

        boolean deliveryFinished = stream.isDeliveryFinished();
        if (!deliveryFinished && !(this.serverMode && this.isLocalStream(stream.streamId()))) {
            return;
        }
        if (this.streams.remove(stream.streamId(), stream)) {
            if (this.lastStream == stream) {
                this.lastStream = null;
            }
            this.removeFromResponseQueue(stream.streamId());
        }
    }

    /**
     * Decodes an HPACK-compressed header block.
     */
    public DefaultHttpHeaders decodeHeaders(byte[] data, int offset, int length) {
        return hpackDecoder.decode(data, offset, length);
    }

    DefaultHttpHeaders decodeHeaders(byte[] data, int offset, int length, Http2MessageFields fields) {
        return hpackDecoder.decode(data, offset, length, fields);
    }

    void discardHeaders(byte[] data, int offset, int length) {
        hpackDecoder.discard(data, offset, length);
    }

    /**
     * Builds a request or response start-line from a decoded HTTP/2 header block.
     */
    HttpObject newStartLine(NetChannel channel, long streamId, Http2MessageFields fields) {
        Http2Stream stream = this.getStream(streamId);
        HttpObject start = this.serverMode ? new ReceivedRequest(this, channel, stream, fields) : new ReceivedResponse(this, channel, stream, fields);
        return start.streamId(streamId);
    }

    /**
     * Queues a PING ACK payload that should be sent to the remote peer.
     */
    public void offerPingAck(byte[] payload) {
        this.reserveControl(64L + payload.length);
        pendingPingAcks.offer(payload);
    }

    /**
     * Queues a WINDOW_UPDATE request that should be sent to the remote peer.
     */
    private void offerWindowUpdate(long streamId, int increment) {
        if (increment > 0) {
            this.reserveControl(68);
            pendingWindowUpdates.offer(new PendingWindowUpdate(streamId, increment));
        }
    }

    void receiveConnectionBytes(int length) {
        if (length > this.receiveWindow) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.FLOW_CONTROL_ERROR, "HTTP/2: connection receive window exceeded");
        }
        this.receiveWindow -= length;
    }

    void receiveStreamBytes(Http2Stream stream, int length) {
        if (!stream.tryReceiveBytes(length)) {
            this.consumeReceivedBytes(null, length);
            throw new HttpProtocolStreamException(stream.streamId(), Http2ErrorCode.FLOW_CONTROL_ERROR, "HTTP/2: stream receive window exceeded");
        }
    }

    void deferConsumedBytes(NetChannel channel, Http2Stream stream, int length) {
        synchronized (this.pendingCreditStreams) {
            if (this.creditDeliveryClosed) {
                return;
            }

            if (stream.deferConsumedBytes(length)) {
                this.pendingCreditStreams.addLast(stream);
            }
            if (this.creditDeliveryPending) {
                return;
            }

            this.creditDeliveryPending = true;
        }

        // One task per pending connection batch; no task or retained payload per released chunk.
        SoContextService service = (SoContextService) channel.getContext();
        service.submitSoTask(new SimpleTask(() -> {
            if (channel.isClose()) {
                this.closeCreditDelivery();
            } else {
                channel.fireEvent(Http2DecoderContent.class, this);
            }
        }), null).onFailed(future -> {
            this.closeCreditDelivery();
            channel.closeNow();
        });
    }

    boolean drainConsumedBytes() {
        boolean changed = false;
        while (true) {
            Http2Stream stream;
            int length;
            synchronized (this.pendingCreditStreams) {
                stream = this.pendingCreditStreams.pollFirst();
                if (stream == null) {
                    this.creditDeliveryPending = false;
                    return changed;
                }

                length = stream.drainConsumedBytes();
            }

            changed |= this.consumeReceivedBytes(stream, length);
            this.retireCompletedStream(stream);
        }
    }

    private void closeCreditDelivery() {
        synchronized (this.pendingCreditStreams) {
            this.creditDeliveryClosed = true;
            Http2Stream stream;
            while ((stream = this.pendingCreditStreams.pollFirst()) != null) {
                stream.drainConsumedBytes();
            }
            this.creditDeliveryPending = false;
        }
    }

    boolean consumeReceivedBytes(Http2Stream stream, int length) {
        return this.recordConsumedBytes(stream, length) && this.returnReceiveCredit(stream);
    }

    // Called under the pipeline lock. Most releases only accumulate credit.
    boolean recordConsumedBytes(Http2Stream stream, int length) {
        if (this.receiveFailed || length <= 0) {
            return false;
        }

        this.consumedConnectionBytes += length;
        if (stream != null && this.getStream(stream.streamId()) == stream && stream.canReceiveData()) {
            stream.recordConsumedBytes(length);
            return this.connectionCreditDue() || this.streamCreditDue(stream);
        }
        return this.connectionCreditDue();
    }

    boolean returnReceiveCredit(Http2Stream stream) {
        if (this.receiveFailed) {
            return false;
        }

        int pendingBefore = this.pendingWindowUpdates.size();
        if (this.connectionCreditDue()) {
            this.offerWindowUpdate(0, this.consumedConnectionBytes);
            this.consumedConnectionBytes = 0;
        }
        if (stream != null && this.getStream(stream.streamId()) == stream && stream.canReceiveData()) {
            this.returnStreamCredit(stream);
        }
        return this.pendingWindowUpdates.size() > pendingBefore;
    }

    private boolean connectionCreditDue() {
        return this.consumedConnectionBytes > 0 && (this.consumedConnectionBytes >= this.localSettings.connectionWindowSize() / 2 || this.receiveWindow <= 0);
    }

    private boolean streamCreditDue(Http2Stream stream) {
        return stream.isReceiveCreditDue(Math.max(1, this.initialReceiveWindow / 2));
    }

    private void returnStreamCredit(Http2Stream stream) {
        if (this.streamCreditDue(stream)) {
            this.offerWindowUpdate(stream.streamId(), stream.consumedBytes());
            stream.clearConsumedBytes();
        }
    }

    void receiveWindowUpdateSent(long streamId, int increment) {
        if (streamId == 0) {
            this.receiveWindow = Math.addExact(this.receiveWindow, increment);
        } else {
            Http2Stream stream = this.getStream(streamId);
            if (stream != null) {
                stream.adjustReceiveWindow(increment);
            }
        }
    }

    boolean inputClosing() {
        return this.inputPhase != InputPhase.OPEN;
    }

    void beginInputClose() {
        if (this.inputPhase == InputPhase.OPEN) {
            this.inputPhase = InputPhase.DRAINING;
        }
    }

    boolean inputEnded() {
        return this.inputPhase == InputPhase.ENDED;
    }

    void endInput() {
        this.inputPhase = InputPhase.ENDED;
    }

    boolean hasPendingReceived() {
        return !this.pendingReceived.isEmpty();
    }

    boolean receiveFailed() {
        return this.receiveFailed;
    }

    void failReceiving() {
        this.receiveFailed = true;
        this.closeOpenHeaderBlock();
        this.closeCreditDelivery();

        HttpObject message;
        while ((message = this.pendingReceived.poll()) != null) {
            message.release();
        }
        this.pendingReceiveWeight = 0;
    }

    HttpObject pollReceived() {
        HttpObject message = this.pendingReceived.poll();
        if (message != null) {
            this.pendingReceiveWeight -= receiveWeight(message);
            this.markReceivedPublished(message);
        }
        return message;
    }

    /** Takes ownership, including when the bounded protocol backlog cannot accept the message. */
    boolean offerReceived(ProtoSndQueue<HttpObject> output, HttpObject message) {
        if (output != null && this.pendingReceived.isEmpty() && output.hasSlot()) {
            this.markReceivedPublished(message);
            output.offerMessage(message);
            return true;
        }

        long weight = receiveWeight(message);
        long limit = Math.max(65535, Math.min(1048576, this.localSettings.maxHeaderListSize()));
        if (weight > limit - this.pendingReceiveWeight) {
            this.receiveFailed = true;
            message.release();
            throw new HttpProtocolConnectionException(Http2ErrorCode.ENHANCE_YOUR_CALM, "HTTP/2: pending receive metadata limit exceeded");
        }

        this.pendingReceived.add(message);
        this.pendingReceiveWeight += weight;
        return false;
    }

    void publishStreamEnd(ProtoSndQueue<HttpObject> output, long streamId) {
        if (this.partitionLifecycles.isEmpty()) {
            return;
        }

        for (Http2ObjectStreamManager.Lifecycle lifecycle : this.partitionLifecycles.values()) {
            if (lifecycle.defaultManagers > 0) {
                Http2StreamEnd end = new Http2StreamEnd(streamId);
                if (output.hasSlot()) {
                    output.offerMessage(end);
                } else {
                    // Only the just-published tail can have a pending marker. It must
                    // precede the already decoded objects still waiting for a slot.
                    this.pendingReceived.addFirst(end);
                    this.pendingReceiveWeight += receiveWeight(end);
                }
                return;
            }
        }
    }

    private void markReceivedPublished(HttpObject message) {
        if (!(message instanceof HttpRequest || message instanceof HttpResponse || message instanceof LastHttpContent) || Http2MessageFields.informational(message)) {
            return;
        }

        Http2Stream stream = this.getStream(message.streamId());
        if (stream != null) {
            if (message instanceof HttpRequest || message instanceof HttpResponse) {
                stream.markInitialObjectPublished();
            }
            if (message instanceof LastHttpContent) {
                stream.markTerminalObjectPublished();
                this.retireCompletedStream(stream);
            }
        }
    }

    private static long receiveWeight(HttpObject object) {
        // DATA payload is already bounded by flow credit; bound its per-frame metadata as well.
        long weight = 64;
        if (object instanceof HttpHeaders fields) {
            for (String name : fields.headerNames()) {
                for (String value : fields.getValues(name)) {
                    weight += 32L + name.length() + value.length();
                }
            }
        } else if (object instanceof HttpRequest) {
            weight += ((HttpRequest) object).uri().length();
        }
        return weight;
    }

    /**
     * Records the stream ID of a completed request for later response association.
     */
    public void offerResponseStreamId(long streamId) {
        responseStreamIdQueue.offer(streamId);
    }

    // A caller can cancel its own wait without cancelling connection-wide readiness.
    Future<Void> whenPeerSettingsReceived() {
        BasicFuture<Void> waiter = new BasicFuture<>();
        this.peerSettings.onCompleted(f -> waiter.completed(null));
        this.peerSettings.onFailed(f -> waiter.failed(f.getCause()));
        return waiter;
    }

    // Only a non-ACK SETTINGS frame counts. The h2c HTTP2-Settings header does not.
    void settingsReceived() {
        this.markSettingsAckPending();
        if (!this.peerSettings.isDone()) {
            this.peerSettings.completed(null);
        }
    }

    void connectionClosed() {
        if (!this.peerSettings.isDone()) {
            this.peerSettings.failed(new HttpProtocolStateException("Connection closed before HTTP/2 SETTINGS"));
        }
    }

    /**
     * Marks that the next SND cycle must send a SETTINGS ACK.
     */
    public void markSettingsAckPending() {
        this.reserveControl(64);
        this.pendingSettingsAcks++;
    }

    /**
     * Marks that the given stream currently owns an open fragmented header block.
     */
    void openHeaderBlockOn(long streamId, long promisedStreamId, ByteBuf block, boolean endStream, long errorCode) {
        this.openHeaderBlockStreamId = streamId;
        this.openPromisedStreamId = promisedStreamId;
        this.openHeaderBlock = block;
        this.openHeaderEndStream = endStream;
        this.openHeaderErrorCode = errorCode;
    }

    ByteBuf openHeaderBlock() {
        return this.openHeaderBlock;
    }

    boolean openHeaderEndStream() {
        return this.openHeaderEndStream;
    }

    long openHeaderErrorCode() {
        return this.openHeaderErrorCode;
    }

    /**
     * Clears the marker for the currently active fragmented header block.
     */
    public void closeOpenHeaderBlock() {
        if (this.openHeaderBlock != null) {
            this.openHeaderBlock.free();
            this.openHeaderBlock = null;
        }
        this.openHeaderBlockStreamId = -1;
        this.openPromisedStreamId = -1;
        this.openHeaderEndStream = false;
        this.openHeaderErrorCode = -1;
    }

    /**
     * Records a remote SETTINGS parameter. It constrains outbound encoding, not the inbound HPACK table.
     */
    public void applyRemoteSetting(int id, long value) {
        if (!this.serverMode && id == Http2Settings.SETTINGS_ENABLE_PUSH && value == 1) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: a server must not enable push");
        }

        int oldInitialWindow = this.remoteSettings.initialWindowSize();
        try {
            remoteSettings.applySetting(id, value);
        } catch (IllegalArgumentException e) {
            long code = id == Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE ? Http2ErrorCode.FLOW_CONTROL_ERROR : Http2ErrorCode.PROTOCOL_ERROR;
            throw new HttpProtocolConnectionException(code, "HTTP/2: invalid SETTINGS value: " + e.getMessage());
        }

        if (id == Http2Settings.SETTINGS_HEADER_TABLE_SIZE) {
            this.pendingHeaderTableSize = Math.min(this.pendingHeaderTableSize, value);
        }
        if (id == Http2Settings.SETTINGS_INITIAL_WINDOW_SIZE) {
            int delta = this.remoteSettings.initialWindowSize() - oldInitialWindow;
            for (Http2Stream stream : this.streams.values()) {
                if (stream.canSendData()) {
                    long adjusted = (long) stream.sendWindow() + delta;
                    if (adjusted > Integer.MAX_VALUE) {
                        throw new HttpProtocolConnectionException(Http2ErrorCode.FLOW_CONTROL_ERROR, "HTTP/2: SETTINGS caused stream window overflow");
                    }

                    stream.sendWindow((int) adjusted);
                }
            }
        }
    }

    void applyPendingEncoderSettings(Http2EncoderContent encoder) {
        if (this.pendingHeaderTableSize != Long.MAX_VALUE) {
            // A later increase must still let HPACK evict entries at the lowest intervening limit.
            encoder.maxHeaderTableSize(this.pendingHeaderTableSize);
            encoder.maxHeaderTableSize(this.remoteSettings.headerTableSize());
            this.pendingHeaderTableSize = Long.MAX_VALUE;
        }
    }

    void markLocalSettingsSent(int advertisedHeaderTableSize) {
        this.localSettings.headerTableSize(advertisedHeaderTableSize);
        this.settingsPhase = SettingsPhase.AWAITING_ACK;
        this.localSettingsSentAtNanos = System.nanoTime();
        this.applyInitialReceiveWindow(Math.max(65535, this.localSettings.initialWindowSize()));
    }

    /** RFC 9113 Section 6.5.3: a peer that never acknowledges our SETTINGS is closed with SETTINGS_TIMEOUT. */
    void checkSettingsTimeout() {
        if (this.settingsPhase == SettingsPhase.AWAITING_ACK && System.nanoTime() - this.localSettingsSentAtNanos > SETTINGS_ACK_TIMEOUT_NANOS) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.SETTINGS_TIMEOUT, "HTTP/2: SETTINGS not acknowledged within 15 seconds");
        }
    }

    void acknowledgeLocalSettings() {
        if (this.settingsPhase == SettingsPhase.AWAITING_ACK) {
            // RFC 9113 §4.3.1 makes both table size increases and reductions effective on ACK.
            this.hpackDecoder.setMaxHeaderTableSize((int) this.localSettings.headerTableSize());
            this.settingsPhase = SettingsPhase.ACKNOWLEDGED;
            this.applyInitialReceiveWindow(this.localSettings.initialWindowSize());
        }
    }

    private void applyInitialReceiveWindow(int window) {
        int delta = window - this.initialReceiveWindow;
        this.initialReceiveWindow = window;
        for (Http2Stream stream : this.streams.values()) {
            stream.adjustReceiveWindow(delta);
            if (stream.canReceiveData()) {
                this.returnStreamCredit(stream);
            }
        }
    }

    private boolean remotePushEnabled() {
        return this.remoteSettings.enablePush();
    }

    boolean remoteConnectEnabled() {
        return this.remoteSettings.enableConnectProtocol();
    }

    long peekResponseStreamId() {
        Long id = this.responseStreamIdQueue.peek();
        return id != null ? id : -1;
    }

    void recordSentReset(long streamId) {
        if (this.serverMode || !this.isLocalStream(streamId) || this.localPushDisabledAndAcknowledged()) {
            return;
        }
        if (this.resetPushParents == null) {
            this.resetPushParents = new HashSet<>();
        }
        // Preserve the reset exception without retaining closed stream objects or unbounded history.
        if (this.resetPushParents.size() >= MAX_RESET_PUSH_PARENTS && !this.resetPushParents.contains(streamId)) {
            throw new HttpProtocolConnectionException(Http2ErrorCode.ENHANCE_YOUR_CALM, "HTTP/2: reset push parent history limit exceeded");
        }
        this.resetPushParents.add(streamId);
    }

    boolean hasSentResetForPushParent(long streamId) {
        return this.resetPushParents != null && this.resetPushParents.contains(streamId);
    }

    boolean localPushDisabledAndAcknowledged() {
        return this.settingsPhase == SettingsPhase.ACKNOWLEDGED && !this.localSettings.enablePush();
    }

    /**
     * Records the highest peer-initiated stream whose message has been processed.
     */
    public void setLastEmittedStreamId(long streamId) {
        if (!this.isLocalStream(streamId)) {
            this.lastEmittedStreamId = Math.max(this.lastEmittedStreamId, streamId);
        }
    }

    /**
     * Returns the initial flow-control window size negotiated with the remote peer.
     */
    public int remoteInitialWindowSize() {
        return remoteSettings.initialWindowSize();
    }

    /**
     * Returns {@code true} if a HEADERS block is still waiting for CONTINUATION frames.
     */
    public boolean hasOpenHeaderBlock() {
        return this.openHeaderBlockStreamId > 0;
    }

    /**
     * Returns the stream ID that currently owns the open header block, or -1 if none exists.
     */
    public long openHeaderBlockStreamId() {
        return this.openHeaderBlockStreamId;
    }

    /**
     * Returns the promised stream ID associated with the currently open PUSH_PROMISE block, or -1 if none exists.
     */
    public long openPromisedStreamId() {
        return this.openPromisedStreamId;
    }

    // poll (called by Http2ObjectEncoder during the SND cycle)

    /**
     * Polls the next response stream ID, or -1 when the queue is empty.
     */
    public long pollResponseStreamId() {
        Long id = this.responseStreamIdQueue.poll();
        return id != null ? id : -1;
    }

    /**
     * Polls the next pending PING ACK payload, or {@code null} if none exists.
     */
    public byte[] pollPendingPingAck() {
        byte[] payload = this.pendingPingAcks.poll();
        if (payload != null) {
            this.releaseControl(64L + payload.length);
        }
        return payload;
    }

    /**
     * Polls the next pending WINDOW_UPDATE request, or {@code null} if none exists.
     */
    public PendingWindowUpdate pollPendingWindowUpdate() {
        PendingWindowUpdate update;
        while ((update = this.pendingWindowUpdates.poll()) != null) {
            this.releaseControl(68);
            Http2Stream stream = this.streams.get(update.streamId());
            if (update.streamId() == 0 || (stream != null && stream.canReceiveData())) {
                this.receiveWindowUpdateSent(update.streamId(), update.increment());
                return update;
            }
        }

        return null;
    }

    /**
     * Consumes one pending SETTINGS acknowledgment.
     */
    public boolean consumeSettingsAck() {
        if (this.pendingSettingsAcks > 0) {
            this.pendingSettingsAcks--;
            this.releaseControl(64);
            return true;
        }
        return false;
    }

    // All protocol control queues share one budget, including encoder-owned promises.
    void reserveControl(long weight) {
        if (this.controlOverflow || this.pendingControlCount >= MAX_PENDING_CONTROLS || weight > MAX_PENDING_CONTROL_WEIGHT - this.pendingControlWeight) {
            this.controlOverflow = true;
            throw new HttpProtocolConnectionException(Http2ErrorCode.ENHANCE_YOUR_CALM, "HTTP/2: pending control budget exceeded");
        }

        this.pendingControlCount++;
        this.pendingControlWeight += weight;
    }

    void releaseControl(long weight) {
        this.pendingControlCount--;
        this.pendingControlWeight -= weight;
    }

    boolean controlOverflow() {
        return this.controlOverflow;
    }

    // state view (read-only, used by Http2ContextImpl)

    /**
     * Returns {@code true} when the connection preface has been received.
     */
    public boolean isPrefaceReceived() {
        return prefaceReceived;
    }

    /**
     * Returns the highest stream ID currently being tracked.
     */
    public long lastStreamId() {
        long max = 0;
        for (Long id : this.streams.keySet()) {
            if (id > max) {
                max = id;
            }
        }

        return max;
    }

    /**
     * Returns the highest stream ID initiated by the remote peer.
     */
    long lastRemoteInitiatedStreamId() {
        return this.highestRemoteOpenedStreamId;
    }

    /**
     * Returns the highest processed peer-initiated stream ID for GOAWAY.
     */
    public long lastEmittedStreamId() {
        return lastEmittedStreamId;
    }

    /**
     * Returns the {@code SETTINGS_MAX_CONCURRENT_STREAMS} value negotiated with the remote peer.
     */
    public long remoteMaxConcurrentStreams() {
        return remoteSettings.maxConcurrentStreams();
    }

    /**
     * Returns the {@code SETTINGS_MAX_FRAME_SIZE} value negotiated with the remote peer.
     */
    public int remoteMaxFrameSize() {
        return remoteSettings.maxFrameSize();
    }

    /**
     * Returns the local settings snapshot currently held by the decoder side.
     * <p>
     * The returned value is a copy, so caller-side modifications do not affect the connection state.
     */
    public Http2Settings localSettings() {
        return new Http2Settings(this.localSettings);
    }

    // release

    /**
     * Releases all stream resources when the connection closes.
     */
    public void releaseAll() {
        // Detach before callbacks can reenter cleanup or remove another stream.
        Http2Stream[] pendingStreams = this.streams.values().toArray(new Http2Stream[0]);
        this.streams.clear();
        this.resetPushParents = null;
        this.lastStream = null;

        this.failReceiving();
        this.closeOpenHeaderBlock();
        this.hpackDecoder.release();
        for (Http2Stream stream : pendingStreams) {
            stream.release();
        }

        partitionLifecycles.clear();
        responseStreamIdQueue.clear();
        pendingPingAcks.clear();
        pendingWindowUpdates.clear();
        pendingSettingsAcks = 0;
        pendingControlCount = 0;
        pendingControlWeight = 0;
    }

    private static int normalizeHeaderListSize(long maxHeaderListSize) {
        if (maxHeaderListSize > Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        return (int) maxHeaderListSize;
    }

    private void releaseStartLine(NetChannel channel, Http2Stream stream) {
        stream.markInitialObjectReleased();
        if (Thread.holdsLock(channel)) {
            this.retireCompletedStream(stream);
        } else {
            this.deferConsumedBytes(channel, stream, 0);
        }
    }

    private static final class ReceivedRequest extends DefaultHttpRequest {
        private Http2DecoderContent owner;
        private NetChannel          channel;
        private Http2Stream         stream;

        private ReceivedRequest(Http2DecoderContent owner, NetChannel channel, Http2Stream stream, Http2MessageFields fields) {
            super(HttpVersion.HTTP_2_0, HttpMethod.valueOf(fields.method), fields.path != null ? fields.path : fields.authority);
            this.method(this.method(), fields.methodSensitive);
            this.uri(this.uri(), fields.path != null ? fields.pathSensitive : fields.authoritySensitive);
            this.scheme(fields.scheme, fields.schemeSensitive);

            this.owner = owner;
            this.channel = channel;
            this.stream = stream;
        }

        @Override
        public void release() {
            Http2DecoderContent owner = this.owner;
            NetChannel channel = this.channel;
            Http2Stream stream = this.stream;
            this.owner = null;
            this.channel = null;
            this.stream = null;

            try {
                super.release();
            } finally {
                if (owner != null) {
                    owner.releaseStartLine(channel, stream);
                }
            }
        }
    }

    private static final class ReceivedResponse extends DefaultHttpResponse {
        private final boolean             tunnel;
        private       Http2DecoderContent owner;
        private       NetChannel          channel;
        private       Http2Stream         stream;

        private ReceivedResponse(Http2DecoderContent owner, NetChannel channel, Http2Stream stream, Http2MessageFields fields) {
            super(HttpVersion.HTTP_2_0, HttpStatus.valueOf(fields.status), stream.isReceivedBodyForbidden());
            this.tunnel = stream.isTunnelEstablished();
            this.status(this.status(), fields.statusSensitive);

            this.owner = owner;
            this.channel = channel;
            this.stream = stream;
        }

        @Override
        protected boolean permitsContentCoding() {
            return !this.tunnel && super.permitsContentCoding();
        }

        @Override
        public void release() {
            Http2DecoderContent owner = this.owner;
            NetChannel channel = this.channel;
            Http2Stream stream = this.stream;
            this.owner = null;
            this.channel = null;
            this.stream = null;

            try {
                super.release();
            } finally {
                if (owner != null) {
                    owner.releaseStartLine(channel, stream);
                }
            }
        }
    }

    static final class PendingWindowUpdate {
        private final long streamId;
        private final int  increment;

        private PendingWindowUpdate(long streamId, int increment) {
            this.streamId = streamId;
            this.increment = increment;
        }

        long streamId() {
            return this.streamId;
        }

        int increment() {
            return this.increment;
        }
    }
}
