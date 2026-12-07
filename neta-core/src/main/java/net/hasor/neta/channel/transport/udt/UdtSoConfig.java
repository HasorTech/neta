package net.hasor.neta.channel.transport.udt;
import java.net.InetSocketAddress;
import java.util.function.Supplier;
import net.hasor.neta.channel.transport.udp.UdpSoConfig;

/** Configuration for UDT byte streams and message channels over UDP. */
public final class UdtSoConfig extends UdpSoConfig {
    private boolean                                     messageMode;
    private InetSocketAddress                           rendezvousAddress;
    private Supplier<? extends UdtCongestionController> congestionControllerFactory;

    public UdtSoConfig() {
        super(UdtProvider.NAME);
        setRcvPacketSize(65535);
    }

    /** Use message sockets at both endpoints. The channel receives UdtMessage objects. */
    public void setMessageMode(boolean messageMode) {
        this.messageMode = messageMode;
    }

    public boolean isMessageMode() {
        return this.messageMode;
    }

    /** Local UDP address for a native simultaneous open via NetManager.connectAsync. */
    public void setRendezvousAddress(InetSocketAddress localAddress) {
        if (localAddress != null && (localAddress.isUnresolved() || localAddress.getPort() == 0)) {
            throw new IllegalArgumentException("UDT rendezvous requires a resolved local address and a fixed UDP port");
        }
        this.rendezvousAddress = localAddress;
    }

    public InetSocketAddress getRendezvousAddress() {
        return this.rendezvousAddress;
    }

    /** Set a factory that returns a fresh controller per native connection, or null for the default. */
    public void setCongestionControllerFactory(Supplier<? extends UdtCongestionController> factory) {
        this.congestionControllerFactory = factory;
    }

    public Supplier<? extends UdtCongestionController> getCongestionControllerFactory() {
        return this.congestionControllerFactory;
    }
}
