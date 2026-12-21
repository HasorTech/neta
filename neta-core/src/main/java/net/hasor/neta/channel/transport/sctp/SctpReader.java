/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.util.concurrent.atomic.AtomicReference;
import com.sun.nio.sctp.MessageInfo;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.SoRcvException;

/** One scratch buffer per listener or outgoing socket. Only the manager's selector borrows it. */
final class SctpReader {
    private final SoContextService            context;
    private final SelectableChannel           owner;
    private final AtomicReference<ByteBuffer> buffer;

    SctpReader(SoContextService context, SelectableChannel owner, SctpSoConfig config) {
        this.context = context;
        this.owner = owner;
        this.buffer = new AtomicReference<>(context.getByteBufAllocator().jvmBuffer(SctpSoConfigUtils.getRcvPacketSize(config)));
    }

    void close() {
        ByteBuffer scratch = this.buffer.getAndSet(null);
        if (scratch != null && ByteBufUtils.CLEANER != null) {
            ByteBufUtils.CLEANER.freeDirectBuffer(scratch);
        }
    }

    void read(SelectionKey key, SctpChannel channel) {
        ByteBuffer scratch = this.buffer.getAndSet(null);
        if (scratch == null) {
            key.cancel();
            return;
        }
        try {
            com.sun.nio.sctp.SctpChannel socket = (com.sun.nio.sctp.SctpChannel) key.channel();
            scratch.clear();
            MessageInfo info = socket.receive(scratch, channel, SctpNotificationHandler.INSTANCE);
            if (info == null) {
                return;
            }
            // Rearm after each fragment so that a callback can close the listener mid-message.
            key.interestOps(0);
            ByteBuf data = this.context.getByteBufAllocator().buffer(scratch.position());
            try {
                scratch.flip();
                data.writeBuffer(scratch);
                data.markWriter();
                channel.getMonitor().updateRcvCounter(data.readableBytes());
                SctpMessage message = SctpMessage.of(info, data);
                if (this.context.dispatchReceive(() -> this.deliver(key, channel, message))) {
                    data = null;
                } else {
                    key.cancel();
                }
            } finally {
                if (data != null) {
                    data.release();
                }
            }
        } catch (Throwable failure) {
            key.cancel();
            this.context.notifyRcvChannelException(channel.getChannelId(), true, new SoRcvException(failure.getMessage(), failure));
        } finally {
            this.buffer.set(scratch);
            if (!this.owner.isOpen()) {
                this.close();
            }
        }
    }

    private void deliver(SelectionKey key, SctpChannel channel, SctpMessage message) {
        try {
            this.context.notifyRcvChannelData(channel.getChannelId(), message);
        } finally {
            if (this.owner.isOpen()) {
                try {
                    key.interestOps(SelectionKey.OP_READ);
                    key.selector().wakeup();
                } catch (CancelledKeyException ignored) {
                    // Closed during dispatch.
                }
            } else {
                key.cancel();
            }
        }
    }
}
