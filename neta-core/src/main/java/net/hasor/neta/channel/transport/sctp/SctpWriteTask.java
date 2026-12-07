/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.InterruptedByTimeoutException;
import java.nio.channels.ShutdownChannelGroupException;
import java.util.concurrent.TimeUnit;
import com.sun.nio.sctp.MessageInfo;
import com.sun.nio.sctp.SctpChannel;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;

/**
 * Drains outbound SCTP messages on the task executor. Each retry keeps the
 * original message body, stream, and metadata until the socket accepts it or
 * the send fails. The queue owns the message until its send future completes.
 */
class SctpWriteTask extends DefaultSoTask {
    private final SoContextService context;
    private final NetChannel       netChannel;
    private final NetMonitor       monitor;
    private final SctpChannel      channel;
    private final SoSndContext     wContext;

    private SctpMessage sendData;
    private ByteBuffer  sndSwapBuf;
    private int         timeoutRetryCnt = 0;

    /**
     * Create an SCTP send task.
     * @param netChannel the framework channel
     * @param channel the underlying SCTP channel
     * @param wContext the send context
     * @param context the runtime context service
     */
    public SctpWriteTask(NetChannel netChannel, SctpChannel channel, SoSndContext wContext, SoContextService context) {
        this.netChannel = netChannel;
        this.monitor = netChannel.getMonitor();
        this.channel = channel;
        this.wContext = wContext;
        this.context = context;
        this.sndSwapBuf = ByteBuffer.allocate(SctpSoConfigUtils.getSndPacketSize((SctpSoConfig) netChannel.getConfig()));
    }

    /**
     * Execute one send step.
     * <p>This method prepares the current outbound message, writes it to the underlying channel,
     * and finishes or reschedules the task when appropriate.
     * @param retryCnt the current retry counter of this task
     */
    @Override
    protected void doWork(int retryCnt) {
        SoSndData pending = this.wContext.peekData();
        if (pending == null) {
            this.finishTask();
            return;
        }
        if (!this.channel.isOpen()) {
            SoUnfinishedSndException failure = new SoUnfinishedSndException("channel is closed.");
            this.stopSending(failure, failure);
            return;
        }

        if (this.sendData == null) {
            Object next = pending.transferTake();
            if (next instanceof SctpMessage message) {
                this.sendData = message;
            } else if (next instanceof ByteBuf payload) {
                this.sendData = SctpMessage.of(MessageInfo.createOutgoing(null, 0), payload);
            }
        }

        if (this.sendData != null) {
            try {
                ByteBuf payload = this.sendData.getByteBuf();
                int readable = payload.readableBytes();
                if (this.sndSwapBuf.capacity() < readable) {
                    this.sndSwapBuf = ByteBuffer.allocate(readable);
                } else {
                    this.sndSwapBuf.clear();
                    this.sndSwapBuf.limit(readable);
                }

                // Leave the payload cursor in place until this message has finished.
                payload.getBuffer(0, this.sndSwapBuf, readable);
                this.sndSwapBuf.flip();
                int written = this.channel.send(this.sndSwapBuf, this.sendData.getInfo());
                if (written == 0) {
                    this.delayTask(50, TimeUnit.MILLISECONDS);
                    return;
                }

                this.monitor.updateSndCounter(written);
                this.sendData = null;
                this.timeoutRetryCnt = 0;
            } catch (Exception failure) {
                this.handleException(failure);
                return;
            }
        }

        if (!pending.hasReadable()) {
            SoSndData sent = this.wContext.popData();
            if (sent != null) {
                this.submitTask(new SoDelayTask(0)).onFinal(f -> sent.completed());
            }
        }
        this.continueTask();
    }

    private void handleException(Exception cause) {
        if (cause instanceof InterruptedByTimeoutException) {
            SctpSoConfig config = (SctpSoConfig) this.netChannel.getConfig();
            if (this.timeoutRetryCnt < config.getSndWriteRetryCount()) {
                this.timeoutRetryCnt++;
                this.delayTask(config.getSndWriteRetryIntervalMs(), TimeUnit.MILLISECONDS);
                return;
            }

            String retryInfo = this.timeoutRetryCnt > 0 ? ", tried " + this.timeoutRetryCnt + " time(s)" : "";
            String error = "send data timeout with " + config.getSoWriteTimeoutMs() + " milliseconds" + retryInfo + ".";
            this.failCurrentSend(new SoWriteTimeoutException(error));
        } else if (cause instanceof ClosedChannelException || cause instanceof ShutdownChannelGroupException) {
            this.stopSending(new SoCloseException(cause.getMessage(), cause), cause);
        } else {
            this.failCurrentSend(new SoSndException(cause.getMessage(), cause));
        }
    }

    private void failCurrentSend(SoException failure) {
        this.sendData = null;
        this.timeoutRetryCnt = 0;
        SoSndData pending = this.wContext.popData();
        if (pending != null) {
            pending.failed(failure);
        }

        this.context.notifySndChannelException(this.netChannel.getChannelId(), false, failure);
        this.continueTask();
    }

    private void stopSending(SoException failure, Throwable cause) {
        this.sendData = null;
        this.timeoutRetryCnt = 0;
        this.wContext.purge(cause);
        this.context.notifySndChannelException(this.netChannel.getChannelId(), true, failure);
        this.finishTask();
    }

    private Future<?> submitTask(DefaultSoTask task) {
        return this.context.submitSoTask(task, this);
    }
}
