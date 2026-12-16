/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.virtual;
import java.util.ArrayDeque;
import java.util.List;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SoException;
import net.hasor.neta.channel.SoRcvException;
import net.hasor.neta.channel.SoUtils;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;

/**
 * Per-target delivery state owned by {@link VrtTransfer}.
 * <p>Each link binds one source channel ID to one target {@link VrtChannel}. Incoming
 * {@link PlayLoad} objects are staged in {@link #pending} until the single receiver can
 * append them to {@link #cacheQueue}. They are then converted into
 * deliverable objects through {@link VrtTransferHandler}, and finally emitted to the target when
 * {@link #onReceive(int)} sees that the batch condition is met. This is where batch delivery and
 * receive-side object conversion actually happen.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
class VrtTransferLink {
    private static final Logger               logger  = Logger.getLogger(VrtTransferLink.class);
    final                VrtChannel           target;
    private final        VrtTransferHandler   convert;
    private final        ProtoQueue<PlayLoad> cacheQueue;
    private final        ProtoQueue<Object>   tempQueue;
    private final        ArrayDeque<PlayLoad> pending = new ArrayDeque<>();
    private              boolean              receiving;
    private volatile     boolean              closed;

    /**
     * Create a virtual transport link targeting one destination channel.
     * @param target the target channel
     * @param convert the receive-side converter
     */
    VrtTransferLink(VrtChannel target, VrtTransferHandler convert) {
        this.target = target;
        this.convert = convert;
        this.cacheQueue = new ProtoQueue<>(-1);
        this.tempQueue = new ProtoQueue<>(-1);
    }

    /** Only the first arrival needs to schedule delivery. Later arrivals join the same drain. */
    boolean offer(PlayLoad payload) {
        synchronized (this) {
            if (!this.closed) {
                this.pending.add(payload);
                return !this.receiving && this.pending.size() == 1;
            }
        }

        releaseCopy(payload);
        return false;
    }

    void onReceive(int batchSize) {
        boolean more;
        do {
            synchronized (this) {
                if (this.closed) {
                    return;
                }

                this.receiving = true;
                // Custom converters may consume just one packet per invocation.
                this.cacheQueue.offerMessage(this.pending.remove());
            }

            // The converter and the target may close the link or send a reply inline.
            try {
                this.deliver(batchSize);
            } catch (Exception failure) {
                this.tempQueue.clearAndRelease();
                logger.error("transfer to " + this.target.getChannelId() + " failed", failure);
            } finally {
                boolean cleanup;
                synchronized (this) {
                    this.receiving = false;
                    cleanup = this.closed;
                    more = !this.pending.isEmpty();
                }

                if (cleanup) {
                    this.releaseQueues();
                }
            }
        } while (more);
    }

    void close() {
        synchronized (this) {
            if (this.closed) {
                return;
            }

            this.closed = true;
            if (this.receiving) {
                return;
            }
        }

        this.releaseQueues();
    }

    private void releaseQueues() {
        while (!this.pending.isEmpty()) {
            releaseCopy(this.pending.remove());
        }

        ProtoRcvQueue<PlayLoad> input = this.cacheQueue;
        for (String name : input.queueNames()) {
            input.queueView(name).returnToTail();
        }

        while (this.cacheQueue.hasMore()) {
            releaseCopy(this.cacheQueue.takeMessage());
        }

        this.tempQueue.clearAndRelease();
    }

    private static void releaseCopy(PlayLoad payload) {
        // Other outbound objects are borrowed from the sender.
        if (payload.getData() instanceof ByteBuf copy) {
            SoUtils.release(copy);
        }
    }

    private void deliver(int batchSize) {
        if (this.cacheQueue.queueSize() >= batchSize) {
            this.convert.doTransfer(this.cacheQueue, this.tempQueue);
        }

        if (!this.closed && this.tempQueue.hasMore()) {
            int size = this.tempQueue.queueSize();
            List<Object> objects = this.tempQueue.takeMessage(size);

            try {
                this.target.receiveData(objects.toArray());
            } catch (Throwable e) {
                SoException ee = e instanceof SoException ? (SoException) e : new SoRcvException(e.getMessage(), e);
                this.target.receiveError(ee);
            }

            logger.info("transfer to " + this.target.getChannelId() + ", " + size + " packet onReceive.");
        } else {
            int size = this.cacheQueue.queueSize();
            logger.info("transfer to " + this.target.getChannelId() + ", waiting for batch " + size + "/" + batchSize);
        }
    }
}