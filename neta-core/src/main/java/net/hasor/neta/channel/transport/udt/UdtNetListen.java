package net.hasor.neta.channel.transport.udt;
import java.net.InetSocketAddress;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoConfig;
import net.hasor.neta.channel.SoContextService;

final class UdtNetListen extends NetListen {
    UdtNetListen(long channelId, InetSocketAddress address, UdtAsyncServerChannel channel, ProtoInitializer initializer, SoContextService context, SoConfig config) {
        super(channelId, address, address.getPort(), channel, initializer, context, config);
    }
}
