package net.hasor.neta.channel.transport.udt;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;

/** Advances the Neta output queue after UDT cumulatively acknowledges each payload. */
final class UdtWriteTask extends DefaultSoTask {
    private final NetChannel      channel;
    private final SoSndContext    queue;
    private final UdtAsyncChannel transport;
    private       byte[]          pending;
    private       int             messageFlags;
    private       boolean         expires;
    private       long            deadline;
    private       Exception       itemFailure;

    UdtWriteTask(NetChannel channel, SoSndContext queue, UdtAsyncChannel transport) {
        this.channel = channel;
        this.queue = queue;
        this.transport = transport;
    }

    @Override
    protected void doWork(int retryCount) {
        SoSndData item = this.queue.peekData();
        if (item == null) {
            finishTask();
            return;
        }
        try {
            if (this.pending == null)
                prepare(item);
            if (this.pending != null && this.pending.length > 0) {
                int confirmed = this.transport.send(this.pending, this.messageFlags, this.expires, this.deadline);
                if (confirmed == 0) {
                    delayTask(this.transport.writeDelayNanos(), TimeUnit.NANOSECONDS);
                    return;
                }
                if (confirmed < 0) {
                    this.itemFailure = new SoWriteTimeoutException("UDT message lifetime expired");
                } else {
                    this.channel.getMonitor().updateSndCounter(confirmed);
                }
            }
            this.pending = null;
        } catch (Exception failure) {
            failedTask(failure);
            return;
        }
        if (!item.hasReadable() && this.queue.popData() == item) {
            if (this.itemFailure == null) {
                item.completed();
            } else {
                item.failed(this.itemFailure);
                this.itemFailure = null;
            }
        }
        continueTask();
    }

    private void prepare(SoSndData item) {
        if (!this.transport.isMessageMode()) {
            this.pending = item.transferPull();
            return;
        }
        Object value = item.transferTake();
        if (value == null)
            return;
        boolean ordered = true;
        this.expires = false;
        ByteBuf buffer;
        if (value instanceof UdtMessage message) {
            ordered = message.isOrdered();
            this.expires = message.getTimeToLiveMs() >= 0;
            this.deadline = message.deadline();
            buffer = message.getByteBuf();
        } else if (value instanceof ByteBuf body) {
            buffer = body;
        } else {
            this.itemFailure = new IllegalArgumentException("UDT message writes require UdtMessage or ByteBuf");
            return;
        }
        if (buffer.readableBytes() == 0 || buffer.readableBytes() > UdtMessage.MAX_MESSAGE_BYTES) {
            this.itemFailure = new IllegalArgumentException("UDT message size must be between 1 byte and 4 MiB");
            return;
        }
        this.pending = buffer.asByteArray();
        this.messageFlags = this.transport.nextMessageNumber() | (ordered ? UdtMessage.ORDERED : 0);
    }
}
