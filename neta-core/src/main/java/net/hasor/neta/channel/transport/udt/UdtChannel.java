package net.hasor.neta.channel.transport.udt;
import net.hasor.neta.channel.*;

/** One established UDT byte stream. Reads and writes use the normal Neta pipeline. */
public final class UdtChannel extends NetChannel {
    UdtChannel(UdtAsyncChannel session, NetListen listen, ProtoInitializer initializer, SoContextService context) {
        super(session.getChannelId(), new NetMonitor(), listen, initializer, session, context);
    }

    @Override
    protected void checkPendingRead() {
        ((UdtAsyncChannel) this.getAsyncChannel()).resumeReading();
    }
}
