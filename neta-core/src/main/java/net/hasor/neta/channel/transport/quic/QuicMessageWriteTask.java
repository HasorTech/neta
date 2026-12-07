/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.SoSndData;
import net.hasor.neta.channel.SoSndException;
import net.hasor.neta.channel.SoUnfinishedSndException;

/** Owns queued connection-mode messages for one stream, including its flow-credit wait. */
class QuicMessageWriteTask extends QuicCreditWriteTask {
    private static final Logger                               logger = Logger.getLogger(QuicMessageWriteTask.class);
    final                long                                 streamId;
    private final        NetChannel                           channel;
    private final        QuicChannelAsync                     connection;
    private final        Queue<Entry>                         queue  = new ConcurrentLinkedQueue<>();
    private final        QuicChannelAsync.PacingRetry         pacing = new QuicChannelAsync.PacingRetry();
    private              QuicChannelAsync.PreparedQuicMessage prepared;

    QuicMessageWriteTask(NetChannel channel, QuicChannelAsync connection, long streamId) {
        this.channel = channel;
        this.connection = connection;
        this.streamId = streamId;
    }

    static void enqueue(QuicChannelAsync connection, NetChannel channel, SoSndData data) {
        List<QuicMessage> messages = null;
        while (data.hasReadable()) {
            Object value = data.transferTake();
            if (!(value instanceof QuicMessage message)) {
                SoSndException error = new SoSndException("QUIC message mux mode requires QuicMessage outbound data");
                try {
                    connection.getContext().notifySndChannelException(channel.getChannelId(), false, error);
                } finally {
                    data.failed(error);
                }
                return;
            }

            if (messages == null) {
                if (!data.hasReadable()) {
                    connection.enqueueMessage(channel, new Entry(message, new Batch(data, 1)));
                    return;
                }
                messages = new ArrayList<>();
            }
            messages.add(message);
        }

        if (messages == null) {
            data.completed();
            return;
        }

        Batch batch = new Batch(data, messages.size());
        for (QuicMessage message : messages) {
            connection.enqueueMessage(channel, new Entry(message, batch));
        }
    }

    void add(Entry entry) {
        this.queue.add(entry);
    }

    boolean isEmpty() {
        return this.queue.isEmpty();
    }

    @Override
    protected void doWork(int retryCnt) {
        Entry entry = this.queue.peek();
        if (entry == null) {
            finishTask();
            return;
        }

        this.connection.registerStreamWriter(this.streamId, entry.message.priority());
        SoSndException failure = null;
        try {
            if (!this.connection.isOpen()) {
                throw new SoUnfinishedSndException("QUIC connection is closed");
            }

            if (this.prepared == null) {
                this.prepared = this.connection.prepareMessageWrite(entry.message);
            }
            int sent = this.prepared.write(this.connection, this.channel, this.pacing);
            if (sent == QuicChannelAsync.FLOW_BLOCKED) {
                awaitCredit(this.connection, this.streamId, this.connection::isOpen);
                return;
            }

            if (sent < 0) {
                if (this.pacing.delayNanos > 0) {
                    delayTask(this.pacing.retryNanos(), TimeUnit.NANOSECONDS);
                } else {
                    delayTask(1, TimeUnit.MILLISECONDS);
                }
                return;
            }

            if (!this.prepared.isLast()) {
                continueTask();
                return;
            }
        } catch (Throwable e) {
            failure = e instanceof SoSndException sendError ? sendError : new SoSndException(e.getMessage(), e);
        }

        this.prepared = null;
        this.queue.remove();
        try {
            if (failure != null) {
                this.connection.getContext().notifySndChannelException(this.channel.getChannelId(), false, failure);
            }
        } finally {
            entry.batch.finish(failure);
        }
        continueTask();
    }

    void failRemaining(Throwable cause) {
        Entry entry;
        while ((entry = this.queue.poll()) != null) {
            try {
                entry.batch.finish(cause);
            } catch (Throwable callbackFailure) {
                logger.error("QUIC message failure listener threw during cleanup", callbackFailure);
            }
        }
    }

    static final class Entry {
        private final QuicMessage message;
        private final Batch       batch;

        private Entry(QuicMessage message, Batch batch) {
            this.message = message;
            this.batch = batch;
        }

        QuicMessage getMessage() {
            return this.message;
        }
    }

    /** SoSndData owns all its fragments until every stream writer has finished borrowing them. */
    private static final class Batch {
        private final SoSndData data;
        private       int       remaining;
        private       Throwable failure;

        Batch(SoSndData data, int remaining) {
            this.data = data;
            this.remaining = remaining;
        }

        void finish(Throwable cause) {
            synchronized (this) {
                if (this.failure == null) {
                    this.failure = cause;
                }
                if (--this.remaining != 0) {
                    return;
                }
            }
            if (this.failure == null) {
                this.data.completed();
            } else {
                this.data.failed(this.failure);
            }
        }
    }
}
