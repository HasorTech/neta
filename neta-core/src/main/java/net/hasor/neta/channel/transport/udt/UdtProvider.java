package net.hasor.neta.channel.transport.udt;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.channels.DatagramChannel;
import net.hasor.neta.channel.*;

/** Opens independent client endpoints and shared listener sockets for UDT streams. */
public final class UdtProvider implements AsyncChannelProvider {
    public static final String NAME = "UDT";

    /** Create a UDT channel configuration with the transport defaults. */
    public static UdtSoConfig newConfig() {
        return new UdtSoConfig();
    }

    @Override
    public AsyncServerChannel createServerChannel(long id, SoContext context, SocketAddress address, SoConfig config) throws IOException {
        UdtSoConfig udt = (UdtSoConfig) config;
        if (udt.getRendezvousAddress() != null) {
            throw new IllegalArgumentException("UDT rendezvous uses connectAsync");
        }
        DatagramChannel socket = DatagramChannel.open();
        try {
            return new UdtAsyncServerChannel(id, socket, context, address, config);
        } catch (IOException | RuntimeException | Error failure) {
            socket.close();
            throw failure;
        }
    }

    @Override
    public AsyncChannel createClientChannel(long id, SoContext context, SocketAddress address, SoConfig config) throws IOException {
        DatagramChannel socket = DatagramChannel.open();
        try {
            return new UdtAsyncChannel(id, socket, context, address, config, null);
        } catch (IOException | RuntimeException | Error failure) {
            socket.close();
            throw failure;
        }
    }

    @Override
    public void shutdown() {
    }
}
