/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLEngineResult.Status;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.timer.Timeout;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Manages one channel's TLS handshake, encryption and decryption for {@link SslDuplex}.
 * <p>Temporary buffers hold bytes between queue transfers and engine calls:
 * <pre>
 *   inbound:  rcvUp ByteBuf -> inNetData -> unwrap() -> inAppData -> rcvDown
 *   outbound: sndUp ByteBuf -> outAppData -> wrap()  -> outNetData -> sndDown
 * </pre>
 * <p>Initial handshakes and renegotiation publish {@link SslHandshakeEvent} with
 * {@link SslHandshakePhaseEnum#START}, then {@link SslHandshakePhaseEnum#COMPLETE} after
 * successful completion and endpoint identity checks. TLS 1.3 post-handshake work does not
 * start another event pair. Receiving a peer {@code close_notify} in {@link #handlerRcv}
 * publishes {@link SslCloseNotifyEvent}.
 * <p>This handle also owns mode switches, deferred input failures and buffer lifetime.
 * Transport closure is managed by the owning channel.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-18
 * @see SslEngineWrap
 * @see SslHandshakeEvent
 * @see SslContextBasic
 */
class SslHandle {
    private              Timeout            datagramTimer;
    private static final Logger             logger = Logger.getLogger(SslHandle.class);
    private static final ByteBuffer         EMPTY  = ByteBuffer.allocate(0);
    //
    private final        long               channelID;
    private final        ProtoContext       protoCtx;
    private final        String             stackName;
    private final        SslContextBasic    sslContext;
    private final        SslEngineWrap      engine;
    private final        ByteBufAllocator   bufAllocator;
    //
    private volatile     SslStateEnum       state  = SslStateEnum.TLS;
    private volatile     SslHandshakeStatus handshake;
    private              SSLException       pendingInputFailure;
    private              int                operationDepth;
    private              ByteBuffer         inNetData;
    private              ByteBuffer         inAppData;
    private              ByteBuffer         outNetData;
    private              ByteBuffer         outAppData;
    // Number of messages at the head of sndUp that must finish TLS processing before close_notify.
    private              int                tlsMessageCount;
    private volatile     boolean            closeNotifyPending;
    private volatile     boolean            inputClosed;
    private              SoInputCloseEvent  inputEndEvent;

    private boolean isVersion13() {
        String protocol = this.sslContext.getProtocol();
        return StringUtils.equalsIgnoreCase(SslProtocol.TLS_v1_3, protocol) || StringUtils.equalsIgnoreCase(SslProtocol.DTLS_v1_3, protocol);
    }

    public SslHandle(long channelID, ProtoContext protoCtx, String stackName, SslContextBasic sslContext, SslEngineWrap engine) {
        this.channelID = channelID;
        this.protoCtx = protoCtx;
        this.stackName = stackName;
        this.sslContext = sslContext;
        this.engine = engine;
        this.bufAllocator = protoCtx.getSoContext().getByteBufAllocator();
        this.handshake = SslHandshakeStatus.NotHandshaking;
    }

    public boolean isReady() {
        return this.state == SslStateEnum.TLS && this.handshake == SslHandshakeStatus.Finish && !this.inputClosed;
    }

    // --------------------------------------------------------------------------------------------
    // Pipeline entry points and execution lifetime
    // --------------------------------------------------------------------------------------------

    public ProtoStatus processMessage(boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        if (this.state == SslStateEnum.DISPOSED) {
            return ProtoStatus.Next;
        }

        this.operationDepth++;
        try {
            if (!isRcv) {
                this.engine.retransmitDatagramIfDue();
            }
            return isRcv ? (this.inputEndEvent != null ? this.drainInput(rcvUp, rcvDown, sndUp, sndDown) : this.handRcv(rcvUp, rcvDown, sndUp, sndDown)) : this.handSnd(rcvUp, rcvDown, sndUp, sndDown);
        } catch (SSLException failure) {
            return this.failAndClose(isRcv, failure, sndUp, sndDown);
        } finally {
            this.updateDatagramTimer();
            this.endOperation();
        }
    }

    private void updateDatagramTimer() {
        if (this.datagramTimer != null) {
            this.datagramTimer.cancel();
            this.datagramTimer = null;
        }
        if (this.state != SslStateEnum.TLS || this.handshake == SslHandshakeStatus.Closed || this.closeNotifyPending) {
            return;
        }
        long delay = this.engine.retransmissionDelayNanos();
        if (delay >= 0) {
            this.datagramTimer = this.protoCtx.schedule(() -> this.protoCtx.flush(this.stackName), delay, TimeUnit.NANOSECONDS);
        }
    }

    public void endInput(SoInputCloseEvent event) {
        this.inputEndEvent = event;
        event.defer();
    }

    private void finishInput() throws IOException {
        try {
            this.protoCtx.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        } catch (Throwable failure) {
            throw new SSLException("Could not publish TLS input closure", failure);
        }
    }

    private void endOperation() {
        if (--this.operationDepth == 0 && this.state == SslStateEnum.DISPOSED) {
            this.releaseResources();
        }
    }

    private ProtoStatus handRcv(ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        if (this.state == SslStateEnum.FAILED) {
            rcvUp.skipMessage(rcvUp.queueSize());
            sndUp.skipMessage(sndUp.queueSize());
            return ProtoStatus.Next;
        }

        if (this.inputClosed) {
            if (this.state == SslStateEnum.PLAINTEXT_REQUESTED) {
                this.forwardPlaintextInput(rcvUp, rcvDown);
                return ProtoStatus.Next;
            }

            rcvUp.skipMessage(rcvUp.queueSize());
            this.finishInput();
            return ProtoStatus.Next;
        }

        if (!sndDown.hasSlot()) {
            if (this.protoCtx.getConfig().isPrintLog()) {
                logger.info("sslRcv(" + this.channelID + ") rcvDown or sndDown Buffer is full.");
            }
            return ProtoStatus.Next;
        }

        if (this.tryHandshake(true, rcvUp, rcvDown, sndUp, sndDown)) {
            this.handlerRcv(rcvUp, rcvDown, sndUp, sndDown);
        }

        if (this.inputClosed && !this.hasPendingInput()) {
            if (this.state == SslStateEnum.PLAINTEXT_REQUESTED) {
                this.forwardPlaintextInput(rcvUp, rcvDown);
            } else {
                this.discardInput(rcvUp);
                this.finishInput();
                return ProtoStatus.Next;
            }
        }
        return ProtoStatus.Next;
    }

    private ProtoStatus handSnd(ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        if (this.state == SslStateEnum.FAILED) {
            sndUp.skipMessage(sndUp.queueSize());
            return ProtoStatus.Next;
        }
        if (this.pendingInputFailure != null) {
            return ProtoStatus.Next;
        }

        if (this.state == SslStateEnum.PLAINTEXT_REQUESTED) {
            if (!this.flushCloseNotify(sndUp, sndDown) || !this.inputClosed) {
                return ProtoStatus.Next;
            }

            sndDown.offerMessage(sndUp.takeMessage(Math.min(sndUp.queueSize(), sndDown.slotSize())));
            return ProtoStatus.Next;
        }

        if (!sndDown.hasSlot()) {
            if (this.protoCtx.getConfig().isPrintLog()) {
                logger.info("sslSnd(" + this.channelID + ") rcvDown or sndDown Buffer is full.");
            }
            return ProtoStatus.Next;
        }

        if (this.tryHandshake(false, rcvUp, rcvDown, sndUp, sndDown)) {
            this.handlerSnd(rcvUp, rcvDown, sndUp, sndDown);
        }
        return ProtoStatus.Next;
    }

    private ProtoStatus drainInput(ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        if (this.state == SslStateEnum.FAILED) {
            rcvUp.skipMessage(rcvUp.queueSize());
            // Fatal TLS termination is not an authenticated end of the plaintext stream.
            return ProtoStatus.Next;
        }
        if (this.pendingInputFailure != null) {
            if (rcvDown.slotSize() < rcvDown.getCapacity()) {
                return ProtoStatus.Next;
            }
            throw this.pendingInputFailure;
        }

        try {
            ProtoStatus status = this.handRcv(rcvUp, rcvDown, sndUp, sndDown);
            if (this.inputClosed && this.state != SslStateEnum.PLAINTEXT_REQUESTED && !this.hasPendingInput()) {
                return status;
            }

            if (!rcvDown.hasSlot() || !sndDown.hasSlot() || this.hasPendingInput()) {
                return ProtoStatus.Next;
            }

            if (!this.inputClosed) {
                this.closeInput();
            }

            if (!rcvUp.hasMore()) {
                this.finishInput();
            }
            return ProtoStatus.Next;
        } catch (SSLException failure) {
            // Deliver already decrypted records before the fatal EOF retires the pipeline.
            if (rcvDown.slotSize() == rcvDown.getCapacity()) {
                throw failure;
            }

            this.pendingInputFailure = failure;
            return ProtoStatus.Next;
        }
    }

    private int fillPlaintextBuffer(ProtoRcvQueue<ByteBuf> src) {
        this.consumePlaintext(src, 0);
        int start = this.outAppData.position();
        int messageLimit = this.closeNotifyPending ? Math.min(this.tlsMessageCount, src.queueSize()) : src.queueSize();
        if (messageLimit == 0 || !this.outAppData.hasRemaining()) {
            return 0;
        }

        ByteBuf first = src.peekMessage();
        if (messageLimit == 1 || first.readableBytes() >= this.outAppData.capacity()) {
            int length = Math.min(first.readableBytes() - start, this.outAppData.remaining());
            first.getBuffer(start, this.outAppData, length);
            this.tlsMessageCount = Math.max(this.tlsMessageCount, 1);
            return length;
        }

        // Buffered bytes still belong to the queue's readable prefix. Skip that prefix when
        // appending more data; only consumePlaintext advances the original messages.
        int offset = start;
        List<ByteBuf> messages = src.peekMessage(Math.min(messageLimit, 16));

        for (int index = 0; index < messageLimit && this.outAppData.hasRemaining(); index++) {
            if (index == messages.size()) {
                // Grow the peek window only as needed to fill this buffer, even on unbounded queues.
                int nextSize = (int) Math.min(messageLimit, (long) messages.size() * 2);
                messages = src.peekMessage(nextSize);
            }

            ByteBuf data = messages.get(index);
            int readable = data.readableBytes();
            if (offset >= readable) {
                offset -= readable;
                continue;
            }

            int length = Math.min(readable - offset, this.outAppData.remaining());
            data.getBuffer(offset, this.outAppData, length);
            this.tlsMessageCount = Math.max(this.tlsMessageCount, index + 1);
            offset = 0;
        }

        return this.outAppData.position() - start;
    }

    private void consumePlaintext(ProtoRcvQueue<ByteBuf> src, int length) {
        while (src.hasMore()) {
            ByteBuf data = src.peekMessage();
            if (length == 0 && data.readableBytes() > 0) {
                break;
            }

            int consumed = Math.min(length, data.readableBytes());
            data.skipReadableBytes(consumed);
            data.markReader();
            length -= consumed;
            if (data.readableBytes() == 0) {
                this.tlsMessageCount = Math.max(0, this.tlsMessageCount - 1);
                src.skipMessage(1);
            }
        }
    }

    private int bufferToQueue(ByteBuffer src, ProtoSndQueue<ByteBuf> dst) {
        int length = src.remaining();
        if (length > 0) {
            if (!dst.hasSlot()) {
                return 0;
            }

            int position = src.position();
            ByteBuf byteBuf = this.bufAllocator.buffer(length);
            boolean accepted = false;

            try {
                byteBuf.write(src);
                byteBuf.markWriter();
                accepted = dst.offerMessage(byteBuf);
                return accepted ? length : 0;
            } finally {
                if (!accepted) {
                    src.position(position);
                    byteBuf.release();
                }
            }
        }
        return length;
    }

    // --------------------------------------------------------------------------------------------
    //
    // Handshake
    //
    // --------------------------------------------------------------------------------------------

    private boolean tryHandshake(boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        if (this.handshake == SslHandshakeStatus.Finish) {
            HandshakeStatus status = this.engine.getHandshakeStatus();
            if (status == HandshakeStatus.NOT_HANDSHAKING || status == HandshakeStatus.FINISHED) {
                return true;
            }

            if (this.isVersion13()) {
                this.doHandshake(rcvUp, rcvDown, sndUp, sndDown);
                return this.handshake == SslHandshakeStatus.Finish;
            }

            if (!this.beginRenegotiation(status, sndUp)) {
                return true;
            }
        }

        if (this.handshake == SslHandshakeStatus.Closed) {
            // Closed TLS state cannot accept ciphertext or encrypt queued application data.
            rcvUp.skipMessage(rcvUp.queueSize());
            sndUp.skipMessage(sndUp.queueSize());
            return false;
        }

        this.consumePlaintext(sndUp, 0);

        if (this.handshake == SslHandshakeStatus.NotHandshaking) {
            String provider = this.sslContext instanceof OpenSslContext ? "OpenSSL" : "JSSE";
            logger.info("sslHandshake(" + this.channelID + ") begin, provider=" + provider + ".");
            this.sslContext.clearSessionMetadata();
            this.engine.beginHandshake();
            this.inAppData = this.resizingBuffer(null, this.engine.getApplicationBufferSize());
            this.inNetData = this.resizingBuffer(null, this.engine.getPacketBufferSize());
            this.outAppData = this.resizingBuffer(null, this.engine.getApplicationBufferSize());
            this.outNetData = this.resizingBuffer(null, this.engine.getPacketBufferSize());
            if (!this.startHandshake(SslHandshakeStatus.Initial, sndUp)) {
                return false;
            }
        }

        if (this.closeNotifyPending) {
            this.flushCloseNotify(sndUp, sndDown);
            return false;
        }

        if (this.handshake.isHandshaking()) {
            try {
                this.doHandshake(rcvUp, rcvDown, sndUp, sndDown);
            } catch (IOException e) {
                String type = isRcv ? "rcv" : "snd";
                if (this.protoCtx.getConfig().isPrintLog()) {
                    logger.error("sslHandshake(" + this.channelID + ") " + type + "Failed: " + e.getMessage(), e);
                } else {
                    logger.error("sslHandshake(" + this.channelID + ") " + type + "Failed: " + e.getMessage());
                }
                throw e;
            }
        }

        return this.handshake == SslHandshakeStatus.Finish;
    }

    private boolean beginRenegotiation(HandshakeStatus status, ProtoRcvQueue<ByteBuf> sndUp) {
        if (this.handshake != SslHandshakeStatus.Finish) {
            return false;
        }

        boolean closing = this.closeNotifyPending || this.inputClosed || this.engine.isOutboundDone();
        boolean handshakeIdle = status == HandshakeStatus.NOT_HANDSHAKING || status == HandshakeStatus.FINISHED;
        if (closing || handshakeIdle) {
            return false;
        }

        // TLS 1.3 post-handshake work does not emit another START/COMPLETE event pair.
        boolean tls13 = this.isVersion13();
        if (tls13) {
            return false;
        }

        logger.info("sslHandshake(" + this.channelID + ") renegotiation begin.");
        this.startHandshake(SslHandshakeStatus.Renegotiating, sndUp);
        return true;
    }

    private boolean startHandshake(SslHandshakeStatus status, ProtoRcvQueue<ByteBuf> sndUp) {
        this.handshake = status;
        boolean initial = status == SslHandshakeStatus.Initial;
        NetChannel channel = (NetChannel) this.protoCtx.getChannel();
        boolean wasClosing = channel.isClose();

        channel.fireEvent(SslHandshakeEvent.class, new SslHandshakeEvent(this.sslContext, SslHandshakePhaseEnum.START, initial));

        if (!wasClosing && channel.isClose()) {
            this.afterClose(sndUp);
            return false;
        }

        return true;
    }

    /** Drives engine handshake work from either the receive or send path. */
    private void doHandshake(ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        HandshakeStatus hs = this.engine.getHandshakeStatus();
        while (this.handshake != SslHandshakeStatus.Closed && hs != HandshakeStatus.FINISHED && hs != HandshakeStatus.NOT_HANDSHAKING) {
            if (!rcvDown.hasSlot() || !sndDown.hasSlot()) {
                return;
            }

            HandshakeStatus previous = hs;
            SSLEngineResult result;
            switch (hs.name()) {
                case "NEED_UNWRAP":
                case "NEED_UNWRAP_AGAIN":
                    result = this.handshakeUnwrap(rcvUp, rcvDown);
                    hs = result.getHandshakeStatus();
                    break;
                case "NEED_WRAP":
                    result = this.handshakeWrap(sndDown);
                    hs = result.getHandshakeStatus();
                    break;
                case "NEED_TASK":
                    this.engine.getTask().run();
                    hs = this.engine.getHandshakeStatus();
                    continue;
                default:
                    throw new SSLHandshakeException("inner error ,can't happen.");
            }

            switch (result.getStatus()) {
                case BUFFER_UNDERFLOW: {
                    if (rcvUp.hasMore()) {
                        continue;
                    } else {
                        return;
                    }
                }
                case OK: {
                    if (hs == HandshakeStatus.FINISHED) {
                        // TLS 1.3 post-handshake work has no matching START event.
                        SslHandshakeStatus status = this.handshake;
                        if (!status.isHandshaking()) {
                            return;
                        }

                        boolean initial = status == SslHandshakeStatus.Initial;
                        // Custom trust managers may omit endpoint checks; verify before publishing readiness.
                        JsseUtils.verifyHttpsEndpointIdentity(this.engine.unwrap());
                        this.sslContext.rememberSessionMetadata();
                        this.handshake = SslHandshakeStatus.Finish;
                        String operation = initial ? "finish" : "renegotiation finish";
                        logger.info("sslHandshake(" + this.channelID + ") " + operation + ".");
                        ((NetChannel) this.protoCtx.getChannel()).fireEvent(SslHandshakeEvent.class, new SslHandshakeEvent(this.sslContext, SslHandshakePhaseEnum.COMPLETE, initial));

                        if (this.handshake == SslHandshakeStatus.Closed) {
                            return;
                        }

                        if (sndDown.hasSlot()) {
                            this.wrapPlaintext(sndUp, sndDown);
                        }
                        if (this.inNetData.hasRemaining()) {
                            this.handshakeUnwrap(rcvUp, rcvDown);
                        }
                        return;
                    }
                    if (hs == HandshakeStatus.NEED_UNWRAP && hs == previous && result.bytesConsumed() == 0 && result.bytesProduced() == 0) {
                        // NEED_UNWRAP with no progress waits for another network read.
                        return;
                    }
                    break;
                }
                case CLOSED: {
                    this.flushFinalAlert(sndDown);
                    this.afterClose(sndUp);
                    return;
                }
            }
        }
    }

    /** Queues any remaining TLS alert while output has room. */
    private void flushFinalAlert(ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        this.engine.closeOutbound();
        this.engine.closeInbound();

        if (this.outNetData == null) {
            this.outNetData = this.resizingBuffer(null, this.engine.getPacketBufferSize());
        }

        while (!this.engine.isOutboundDone() && sndDown.hasSlot()) {
            SSLEngineResult res = this.engine.wrap(EMPTY, this.outNetData);
            this.outNetData.flip();
            this.bufferToQueue(this.outNetData, sndDown);
            this.outNetData.compact();
            if (res.bytesProduced() == 0) {
                break;
            }
        }
    }

    private ProtoStatus failAndClose(boolean isRcv, SSLException failure, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
        try {
            this.fail(failure, sndUp, sndDown);
            long channelId = this.protoCtx.getChannel().getChannelId();
            logger.warn("ssl(" + channelId + ") failed: " + failure.getMessage());
            SoContextService service = (SoContextService) this.protoCtx.getSoContext();
            // Publish the cause before closure, even when a handler consumes the error.
            if (isRcv) {
                service.notifyRcvChannelException(channelId, false, new SoRcvException(failure.getMessage(), failure));
            } else {
                service.notifySndChannelException(channelId, false, new SoSndException(failure.getMessage(), failure));
            }
        } finally {
            // Flush TLS and transport output only; application output may never regain credit.
            this.protoCtx.flush().onFinal(sent -> this.protoCtx.getChannel().closeNow());
        }
        return ProtoStatus.Next;
    }

    private void fail(SSLException failure, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
        if (this.state != SslStateEnum.DISPOSED) {
            this.state = SslStateEnum.FAILED;
        }
        this.pendingInputFailure = null;
        try {
            if (this.handshake != SslHandshakeStatus.Closed && this.engine.unwrap() != null) {
                this.flushFinalAlert(sndDown);
            }
        } catch (IOException | RuntimeException alertFailure) {
            if (alertFailure != failure) {
                failure.addSuppressed(alertFailure);
            }
        } finally {
            this.afterClose(sndUp);
        }
    }

    private SSLEngineResult handshakeUnwrap(ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown) throws IOException {
        int rcvTotal = this.engine.readCiphertext(rcvUp, this.inNetData);
        this.inNetData.flip();

        SSLEngineResult result;
        HandshakeStatus hsStatus;
        int consumedBytes = 0;
        int producedBytes = 0;

        do {
            result = this.engine.unwrap(this.inNetData, this.inAppData);
            if (result.getStatus() == Status.BUFFER_OVERFLOW) {
                // Retry with the application buffer size currently reported by the engine.
                this.resizingBufOverflowForUnwrap("sslHandshake");
                result = this.engine.unwrap(this.inNetData, this.inAppData);
            }

            hsStatus = result.getHandshakeStatus();
            consumedBytes += result.bytesConsumed();
            producedBytes += result.bytesProduced();

            // Continue through handshake records; return once application bytes need forwarding
            // or the engine reports a status that the caller must handle.
        } while (result.getStatus() == Status.OK && hsStatus == HandshakeStatus.NEED_UNWRAP && result.bytesConsumed() > 0 && producedBytes == 0);

        if (this.protoCtx.getConfig().isPrintLog()) {
            logger.info("sslHandshake(" + this.channelID + ") Unwrap, " + rcvTotal + "/" + consumedBytes + "/" + producedBytes + " (rcv > decode > data)");
        }

        this.inAppData.flip();
        if (producedBytes > 0) {
            this.bufferToQueue(this.inAppData, rcvDown);
        }

        this.inAppData.compact();
        this.inNetData.compact();
        return result;
    }

    private SSLEngineResult handshakeWrap(ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        // Use empty input for handshake traffic; application writes wait for completion checks.
        SSLEngineResult result = this.engine.wrap(EMPTY, this.outNetData);
        if (result.getStatus() == Status.BUFFER_OVERFLOW) {
            // Retry with the packet buffer size currently reported by the engine.
            this.resizingBufOverflowForWrap("sslHandshake");
            result = this.engine.wrap(EMPTY, this.outNetData);
        }

        int bytesConsumed = result.bytesConsumed();
        int bytesProduced = result.bytesProduced();
        if (this.protoCtx.getConfig().isPrintLog()) {
            logger.info("sslHandshake(" + this.channelID + ") WRAP, 0/" + bytesConsumed + "/" + bytesProduced + " (data > encode > snd)");
        }

        this.outNetData.flip();
        if (bytesProduced > 0) {
            this.bufferToQueue(this.outNetData, sndDown);
        }

        this.outNetData.compact();
        return result;
    }

    private void resizingBufOverflowForUnwrap(String type) {
        int oldAppSize = this.inAppData.capacity();
        int newAppSize = this.engine.getApplicationBufferSize();

        String resizing = oldAppSize + " -> " + newAppSize;
        logger.warn(type + " (" + this.channelID + ") Unwrap BUFFER_OVERFLOW, resizing " + resizing + " (inputAppBuf)");

        this.inAppData = resizingBuffer(this.inAppData, newAppSize);
    }

    private void resizingBufOverflowForWrap(String type) {
        int oldNetSize = this.outNetData.capacity();
        int newNetSize = this.engine.getPacketBufferSize();

        String resizing = oldNetSize + " -> " + newNetSize;
        logger.warn(type + "(" + this.channelID + ") Wrap BUFFER_OVERFLOW, resizing " + resizing + " (outputNetBuf)");

        this.outNetData = resizingBuffer(this.outNetData, newNetSize);
    }

    private ByteBuffer resizingBuffer(ByteBuffer oldBuf, int newSize) {
        ByteBuffer newBuf = this.bufAllocator.jvmBuffer(newSize);

        if (oldBuf != null) {
            ByteBufUtils.CLEANER.freeDirectBuffer(oldBuf);
        }

        return newBuf;
    }

    private void clearBuffers() {
        if (this.inNetData != null) {
            this.inNetData.clear();
        }
        if (this.inAppData != null) {
            this.inAppData.clear();
        }
        if (this.outNetData != null) {
            this.outNetData.clear();
        }
        if (this.outAppData != null) {
            this.outAppData.clear();
        }

        this.tlsMessageCount = 0;
    }

    private void afterClose(ProtoRcvQueue<ByteBuf> sndUp) {
        // TLS termination discards its unconsumed input even when the transport stays open.
        int discarded = this.tlsMessageCount;
        this.tlsMessageCount = 0;
        sndUp.skipMessage(discarded);
        this.clearBuffers();
        this.handshake = SslHandshakeStatus.Closed;
    }

    public void dispose() {
        if (this.state == SslStateEnum.DISPOSED) {
            return;
        }

        this.state = SslStateEnum.DISPOSED;
        this.pendingInputFailure = null;
        this.handshake = SslHandshakeStatus.Closed;
        this.inputClosed = true;
        this.closeNotifyPending = false;
        // A synchronous event callback can close the channel while TLS buffers are still in use.
        if (this.operationDepth == 0) {
            this.releaseResources();
        }
    }

    private void releaseResources() {
        if (this.datagramTimer != null) {
            this.datagramTimer.cancel();
            this.datagramTimer = null;
        }
        ByteBuffer inputNetwork = this.inNetData;
        ByteBuffer inputApplication = this.inAppData;
        ByteBuffer outputNetwork = this.outNetData;
        ByteBuffer outputApplication = this.outAppData;

        // Detach all four buffers before returning any of them to the allocator.
        this.inNetData = null;
        this.inAppData = null;
        this.outNetData = null;
        this.outAppData = null;
        this.tlsMessageCount = 0;

        this.releaseBuffer(inputNetwork);
        this.releaseBuffer(inputApplication);
        this.releaseBuffer(outputNetwork);
        this.releaseBuffer(outputApplication);

        this.engine.releaseEngine();
    }

    private void releaseBuffer(ByteBuffer buffer) {
        if (buffer != null && ByteBufUtils.CLEANER != null) {
            try {
                ByteBufUtils.CLEANER.freeDirectBuffer(buffer);
            } catch (Throwable failure) {
                logger.error("ssl(" + this.channelID + ") staging cleanup failed", failure);
            }
        }
    }

    // --------------------------------------------------------------------------------------------
    //
    // TLS data transfer and shutdown
    //
    // --------------------------------------------------------------------------------------------

    private void handlerRcv(ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        this.inAppData.flip();
        this.bufferToQueue(this.inAppData, rcvDown);
        this.inAppData.compact();
        if (this.inputClosed || this.inAppData.position() > 0) {
            return;
        }

        // Network reads do not follow TLS record boundaries, and queued ciphertext may
        // exceed inNetData's capacity. Alternate filling and unwrapping; compact keeps
        // unconsumed bytes for the next pass. Queue backpressure and handshake/close
        // handling can end this pass before all queued ciphertext has been consumed.
        int totalReceived = 0;
        int totalConsumed = 0;
        int totalProduced = 0;

        boolean keepReading = true;

        while (keepReading) {
            int rcvBatch = this.engine.readCiphertext(rcvUp, this.inNetData);
            totalReceived += rcvBatch;

            if (rcvBatch == 0 && this.inNetData.position() == 0) {
                break;
            }

            // Several complete records may already be buffered; unwrap while output has room.
            while (true) {
                if (!rcvDown.hasSlot()) {
                    return;
                }

                this.inNetData.flip();
                if (!this.inNetData.hasRemaining()) {
                    this.inNetData.compact();
                    break;
                }

                SSLEngineResult result = this.engine.unwrap(this.inNetData, this.inAppData);
                if (result.getStatus() == Status.BUFFER_OVERFLOW) {
                    this.inNetData.compact();
                    this.resizingBufOverflowForUnwrap("sslRcv");
                    continue;
                }

                totalConsumed += result.bytesConsumed();
                totalProduced += result.bytesProduced();
                this.inNetData.compact();

                if (result.getStatus() == Status.OK && this.beginRenegotiation(result.getHandshakeStatus(), sndUp)) {
                    this.tryHandshake(true, rcvUp, rcvDown, sndUp, sndDown);
                    return;
                }

                this.inAppData.flip();
                if (result.bytesProduced() > 0) {
                    this.bufferToQueue(this.inAppData, rcvDown);
                }
                this.inAppData.compact();

                if (result.getStatus() == Status.CLOSED) {
                    this.inputClosed = true;
                    if (this.engine.getHandshakeStatus() == HandshakeStatus.NEED_WRAP) {
                        this.closeNotifyPending = true;
                    }

                    ((NetChannel) this.protoCtx.getChannel()).fireEvent(SslCloseNotifyEvent.class, new SslCloseNotifyEvent(this.sslContext));
                    if (this.state == SslStateEnum.TLS && !this.isVersion13()) {
                        // TLS 1.2 requires an immediate close_notify reply (RFC 5246, 7.2.1).
                        // TLS 1.3 permits the application to keep the write direction open.
                        sndUp.skipMessage(sndUp.queueSize());
                        this.tlsMessageCount = 0;
                        this.outAppData.clear();
                        this.protoCtx.getChannel().shutdownOutput();
                    }
                    return;
                }

                if ((result.getHandshakeStatus() == HandshakeStatus.NEED_TASK || result.getHandshakeStatus() == HandshakeStatus.NEED_WRAP) && this.isVersion13()) {
                    // Run TLS 1.3 tasks or generate their response without waiting for an application write.
                    this.tryHandshake(true, rcvUp, rcvDown, sndUp, sndDown);
                    if (this.handshake != SslHandshakeStatus.Finish || this.engine.getHandshakeStatus() != HandshakeStatus.NOT_HANDSHAKING) {
                        return;
                    }
                }

                // Underflow needs more ciphertext; zero consumption also ends this unwrap loop.
                // Refill from rcvUp if possible, otherwise retain buffered bytes for the next call.
                if (result.getStatus() == Status.BUFFER_UNDERFLOW || result.bytesConsumed() == 0) {
                    break;
                }
            }

            keepReading = rcvUp.hasMore();
        }

        if (this.protoCtx.getConfig().isPrintLog()) {
            logger.info("sslRcv(" + this.channelID + ") [SSL-UNWRAP] cipher=" + totalReceived + " consumed=" + totalConsumed + " plaintext=" + totalProduced);
        }
    }

    private void handlerSnd(ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        this.wrapPlaintext(sndUp, sndDown);
        if (this.beginRenegotiation(this.engine.getHandshakeStatus(), sndUp)) {
            this.tryHandshake(false, rcvUp, rcvDown, sndUp, sndDown);
        }

        this.flushCloseNotify(sndUp, sndDown);
    }

    private void wrapPlaintext(ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        int sndTotal = 0;

        // A wrap call may consume only part of the plaintext. Keep wrapping while output
        // has room and the engine makes progress; unconsumed bytes remain buffered.
        int totalConsumed = 0;
        int totalProduced = 0;

        while (sndDown.hasSlot()) {
            // Append new plaintext to any unconsumed tail so wrap can pack them together.
            sndTotal += this.fillPlaintextBuffer(sndUp);
            this.outAppData.flip();
            if (!this.outAppData.hasRemaining()) {
                this.outAppData.compact();
                break;
            }

            SSLEngineResult result = this.engine.wrap(this.outAppData, this.outNetData);
            this.consumePlaintext(sndUp, result.bytesConsumed());
            if (result.getStatus() == Status.BUFFER_OVERFLOW) {
                this.outAppData.compact();
                this.resizingBufOverflowForWrap("sslSnd");
                continue;
            }

            totalConsumed += result.bytesConsumed();
            totalProduced += result.bytesProduced();

            this.outNetData.flip();
            if (result.bytesProduced() > 0) {
                this.bufferToQueue(this.outNetData, sndDown);
            }
            this.outNetData.compact();
            this.outAppData.compact();

            if (result.getStatus() == Status.CLOSED) {
                this.afterClose(sndUp);
                return;
            }

            if (result.getStatus() == Status.BUFFER_UNDERFLOW) {
                break;
            }

            if (result.bytesConsumed() == 0) {
                // Control traffic can produce ciphertext without consuming application bytes.
                // Retry pending plaintext after that progress; stop if wrap produced nothing.
                if (result.bytesProduced() > 0 && this.outAppData.position() > 0) {
                    continue;
                }

                break;
            }
        }

        if (this.protoCtx.getConfig().isPrintLog()) {
            logger.info("sslSnd(" + this.channelID + ") [SSL-WRAP] plaintext=" + sndTotal + " consumed=" + totalConsumed + " cipher=" + totalProduced);
        }
    }

    private boolean flushCloseNotify(ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws IOException {
        if (this.closeNotifyPending && !this.engine.isOutboundDone()) {
            if (this.tlsMessageCount > 0) {
                this.wrapPlaintext(sndUp, sndDown);
                if (this.tlsMessageCount > 0) {
                    return false;
                }
            }

            this.engine.closeOutbound();
            while (sndDown.hasSlot() && !this.engine.isOutboundDone()) {
                SSLEngineResult res = this.engine.wrap(EMPTY, this.outNetData);
                if (res.bytesProduced() > 0) {
                    this.outNetData.flip();
                    this.bufferToQueue(this.outNetData, sndDown);
                    this.outNetData.compact();
                } else {
                    break;
                }
            }
            this.closeNotifyPending = !this.engine.isOutboundDone();
        }

        return !this.closeNotifyPending;
    }

    /**
     * Requests a TLS {@code close_notify}; this method only sets the pending flag.
     * Set it before scheduling a send pass. {@link #flushCloseNotify} wraps already-staged
     * plaintext before generating the alert, and may need multiple passes when output is full.
     */
    public void signalCloseNotify() {
        if (this.state == SslStateEnum.TLS) {
            this.closeNotifyPending = true;
        }
    }

    public void closeSSL() {
        boolean flush = false;
        synchronized (this.protoCtx.getChannel()) {
            if (this.state != SslStateEnum.TLS) {
                return;
            }

            this.state = SslStateEnum.PLAINTEXT_REQUESTED;
            if (!this.engine.isOutboundDone()) {
                this.closeNotifyPending = true;
                flush = true;
            }
        }
        // Transport callbacks run after the channel lock is released.
        if (flush) {
            this.protoCtx.flush();
        }
    }

    public void openSSL() {
        synchronized (this.protoCtx.getChannel()) {
            if (this.state == SslStateEnum.PLAINTEXT_REQUESTED) {
                this.state = SslStateEnum.TLS;
            }
        }
    }

    public void renegotiate() throws SSLException {
        NetChannel channel = (NetChannel) this.protoCtx.getChannel();
        if (NetChannel.isCurrentThreadInPipeline(channel)) {
            throw new IllegalStateException("Request TLS renegotiation outside the channel pipeline");
        }

        synchronized (channel) {
            boolean closing = this.closeNotifyPending || channel.isClose() || channel.isInputClosed() || channel.isOutputClosed();
            if (!this.isReady() || closing) {
                throw new IllegalStateException("TLS renegotiation requires an open connection with a completed handshake");
            }
            String protocol = this.sslContext.getProtocol();
            boolean tls12 = StringUtils.equalsIgnoreCase(SslProtocol.TLS_v1_2, protocol);
            boolean dtls12 = StringUtils.equalsIgnoreCase(SslProtocol.DTLS_v1_2, protocol) && this.engine.supportsDatagramRenegotiation();
            if (!tls12 && !dtls12) {
                throw new UnsupportedOperationException("Renegotiation requires TLS 1.2 or a DTLS 1.2 engine that supports it");
            }
            if (this.engine.getHandshakeStatus() != HandshakeStatus.NOT_HANDSHAKING) {
                throw new IllegalStateException("TLS renegotiation is already in progress");
            }

            this.engine.unwrap().beginHandshake();
        }

        // Reuse the normal send path to publish START and write the handshake records.
        this.protoCtx.flush(this.stackName);
    }

    void updateKeys() throws SSLException {
        NetChannel channel = (NetChannel) this.protoCtx.getChannel();
        if (NetChannel.isCurrentThreadInPipeline(channel)) {
            throw new IllegalStateException("Request a TLS key update outside the channel pipeline");
        }

        synchronized (channel) {
            boolean closing = this.closeNotifyPending || channel.isClose() || channel.isInputClosed() || channel.isOutputClosed();
            if (!this.isReady() || closing) {
                throw new IllegalStateException("A TLS key update requires an open connection with a completed handshake");
            }
            if (!StringUtils.equalsIgnoreCase(SslProtocol.TLS_v1_3, this.sslContext.getProtocol())) {
                throw new UnsupportedOperationException("Key updates require TLS 1.3");
            }
            if (this.engine.getHandshakeStatus() != HandshakeStatus.NOT_HANDSHAKING) {
                throw new IllegalStateException("The TLS engine is already processing handshake work");
            }
            this.engine.updateKeys();
        }

        this.protoCtx.flush(this.stackName);
    }

    private boolean hasPendingInput() {
        return this.inAppData != null && this.inAppData.position() > 0;
    }

    private void forwardPlaintextInput(ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
        if (this.inNetData != null) {
            this.inNetData.flip();
            this.bufferToQueue(this.inNetData, dst);
            this.inNetData.compact();
            if (this.inNetData.position() > 0) {
                return;
            }
        }

        dst.offerMessage(src.takeMessage(Math.min(src.queueSize(), dst.slotSize())));
    }

    private void discardInput(ProtoRcvQueue<ByteBuf> src) {
        this.inNetData.clear();
        src.skipMessage(src.queueSize());
    }

    private void closeInput() throws IOException {
        if (!this.inputClosed) {
            SSLEngine engine = this.engine.unwrap();
            if (engine == null) {
                throw new SSLException("TLS input ended before handshake");
            }

            // JSSE closeInbound() treats a missing peer alert as fatal and also poisons output.
            // Local cancellation stops unwrap in this handle; dispose closes the engine later.
            if (this.inputEndEvent == null || !this.inputEndEvent.isLocal()) {
                engine.closeInbound();
            }
            this.inputClosed = true;
        }
    }
}
