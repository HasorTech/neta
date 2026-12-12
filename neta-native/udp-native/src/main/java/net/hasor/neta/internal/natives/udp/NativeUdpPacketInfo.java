/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.udp;
import java.io.IOException;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;

/** The UDP packet-info backend for the current operating system. */
public final class NativeUdpPacketInfo {
    private final DatagramChannel channel;
    private final long            handle;
    private final int             localPort;
    private final byte[]          localAddress  = new byte[16];
    private final byte[]          remoteAddress = new byte[16];
    private final int[]           metadata      = new int[7];
    private final Endpoint[]      locals        = new Endpoint[8];
    private final Endpoint[]      peers         = new Endpoint[64];

    public NativeUdpPacketInfo(DatagramChannel channel) throws IOException {
        loadLibrary();
        this.channel = channel;
        this.localPort = ((InetSocketAddress) channel.getLocalAddress()).getPort();
        this.handle = open0(channel);
    }

    public void receive(DatagramChannel channel, ByteBuffer data, Receiver receiver) throws IOException {
        int length;
        Endpoint local;
        Endpoint remote;
        // The transport takes both I/O locks before closing the descriptor.
        synchronized (this) {
            if (this.channel != channel || !channel.isOpen()) {
                return;
            }
            length = receivePacket0(this.handle, data, data.capacity(), this.localAddress, this.remoteAddress, this.metadata);
            if (length < 0) {
                return;
            }
            local = endpoint(this.locals, this.localAddress, this.metadata[0], this.metadata[1], this.metadata[5], this.localPort);
            remote = endpoint(this.peers, this.remoteAddress, this.metadata[2], this.metadata[3], this.metadata[6], this.metadata[4]);
        }
        receiver.onDatagram(local.address, remote.address, data.limit(length));
    }

    public int send(DatagramChannel channel, ByteBuffer data, InetSocketAddress local, InetSocketAddress remote) throws IOException {
        int position = data.position();
        int offset = position;
        byte[] bytes = null;
        if (data.hasArray()) {
            bytes = data.array();
            offset += data.arrayOffset();
        } else if (!data.isDirect()) {
            bytes = new byte[data.remaining()];
            data.duplicate().get(bytes);
            offset = 0;
        }
        int sent;
        synchronized (channel) {
            if (this.channel != channel || !channel.isOpen()) {
                throw new ClosedChannelException();
            }
            Endpoint source = forSend(this.locals, local);
            Endpoint target = forSend(this.peers, remote);
            sent = sendPacket0(this.handle, data, bytes, offset, data.remaining(), source.ipv6, source.ipv4OrScope,
                    target.ipv6, target.ipv4OrScope, remote.getPort());
        }
        data.position(position + sent);
        return sent;
    }

    // The receive loop is the sole writer. Probe adjacent slots for peers sharing a port.
    private static Endpoint endpoint(Endpoint[] cache, byte[] address, int size, int scope, int ipv4, int port) throws IOException {
        int mask = cache.length - 1;
        int index = port & mask;
        for (int probe = 0; probe < 4; probe++) {
            index = (port + probe) & mask;
            Endpoint entry = cache[index];
            if (entry == null) {
                break;
            }
            if (entry.address.getPort() == port && entry.matches(address, size, scope, ipv4)) {
                return entry;
            }
        }

        InetAddress ip = size == 16 ? Inet6Address.getByAddress(null, address, scope) : InetAddress.getByAddress(new byte[] {
                (byte) (ipv4 >>> 24), (byte) (ipv4 >>> 16), (byte) (ipv4 >>> 8), (byte) ipv4 });
        Endpoint entry = new Endpoint(new InetSocketAddress(ip, port));
        cache[index] = entry;
        return entry;
    }

    // Senders may see an older immutable entry. Only reuse bytes for the identical address.
    private static Endpoint forSend(Endpoint[] cache, InetSocketAddress address) {
        for (int probe = 0; probe < 4; probe++) {
            Endpoint entry = cache[(address.getPort() + probe) & (cache.length - 1)];
            if (entry == null) {
                break;
            }
            if (entry.address == address) {
                return entry;
            }
        }
        return new Endpoint(address);
    }

    // IPv4 fits in one JNI integer. Only IPv6 needs a byte array and a scope ID.
    private static final class Endpoint {
        private final InetSocketAddress address;
        private final byte[]            ipv6;
        private final int               ipv4OrScope;

        private Endpoint(InetSocketAddress address) {
            this.address = address;
            if (address.getAddress() instanceof Inet6Address ip) {
                this.ipv6 = ip.getAddress();
                this.ipv4OrScope = ip.getScopeId();
            } else {
                this.ipv6 = null;
                this.ipv4OrScope = ByteBuffer.wrap(address.getAddress().getAddress()).getInt();
            }
        }

        private boolean matches(byte[] bytes, int size, int scope, int ipv4) {
            if (size == 4) {
                return this.ipv6 == null && this.ipv4OrScope == ipv4;
            }
            return this.ipv4OrScope == scope && Arrays.equals(this.ipv6, bytes);
        }
    }

    private static boolean loaded;

    private static synchronized void loadLibrary() throws IOException {
        if (loaded) {
            return;
        }

        var library = NativeLibraryResolver.resolve(NativeUdpPacketInfo.class, "neta_udp", "neta.udp.native");
        try {
            System.load(library.toString());
        } catch (LinkageError failure) {
            throw new IOException("Unable to load the native UDP library: " + library, failure);
        }
        loaded = true;
    }

    @FunctionalInterface
    public interface Receiver {
        void onDatagram(SocketAddress local, SocketAddress remote, ByteBuffer data) throws IOException;
    }

    private static native long open0(DatagramChannel channel) throws IOException;

    private static native int receivePacket0(long handle, ByteBuffer data, int capacity, byte[] local, byte[] remote, int[] metadata) throws IOException;

    private static native int sendPacket0(long handle, ByteBuffer buffer, byte[] data, int offset, int length, byte[] localV6, int localV4OrScope, byte[] remoteV6, int remoteV4OrScope, int remotePort) throws IOException;
}
