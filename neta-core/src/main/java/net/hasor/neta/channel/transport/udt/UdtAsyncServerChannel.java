package net.hasor.neta.channel.transport.udt;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udp.UdpAsyncServerChannel;
import net.hasor.neta.channel.transport.udp.UdpSoConfigUtils;

final class UdtAsyncServerChannel extends UdpAsyncServerChannel {
    private final UdtHandshakeCookie                         cookies  = new UdtHandshakeCookie();
    private final Map<Integer, UdtAsyncChannel>              sessions = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, UdtAsyncChannel>> requests = new ConcurrentHashMap<>();

    UdtAsyncServerChannel(long id, DatagramChannel socket, SoContext context, SocketAddress address, SoConfig config) throws IOException {
        super(id, socket, context, address, config);
    }

    @Override
    public NetListen bind(ProtoInitializer initializer) throws IOException {
        if (UdpSoConfigUtils.getRcvPacketSize(this.soConfig) < 1400) {
            throw new IOException("UDT listener receive packet buffer must hold the negotiated 1400-byte MSS");
        }
        UdpSoConfigUtils.configListen(this.soConfig, this.transport.getChannel());
        var bound = this.bindTransport(false);
        NetListen listen = new UdtNetListen(this.channelId, bound, this, initializer, this.context, this.soConfig);
        try {
            this.context.initChannel(listen, false);
        } catch (Throwable failure) {
            close();
            throw new IOException("UDT listener initialization failed", failure);
        }
        this.transport.startAddressedReceiveLoop((local, remote, packet) -> receive(listen, (InetSocketAddress) local, remote, packet), //
                listen::isClose, () -> this.context.notifyChannelClose(this.channelId, false), //
                e -> this.context.notifyRcvChannelException(this.channelId, false, new SoRcvException(e.getMessage(), e)));
        return listen;
    }

    private synchronized void receive(NetListen listen, InetSocketAddress local, SocketAddress remote, ByteBuffer packet) throws IOException {
        if (packet.remaining() < 16 || !isOpen()) {
            return;
        }
        int dest = packet.getInt(packet.position() + 12);
        if (dest != 0) {
            UdtAsyncChannel session = this.sessions.get(dest);
            if (session != null && remote.equals(session.getRemoteAddress()) && local.equals(session.getLocalAddress())) {
                session.receive(packet);
            }
            return;
        }
        UdtHandshake request = UdtHandshake.decode(packet);
        if (request == null) {
            return;
        }
        InetSocketAddress peer = (InetSocketAddress) remote;
        if (request.type() == UdtHandshake.REQUEST) {
            int cookie = this.cookies.issue(local, peer, request);
            var challenge = new UdtHandshake(request.socketType(), request.socketId(), request.socketId(), request.initialSequence(), request.packetSize(), request.window(), UdtHandshake.REQUEST, cookie);
            this.transport.send(challenge.encode(0, peer.getAddress()), local, peer);
            return;
        }
        if (request.type() != UdtHandshake.RESPONSE || !this.cookies.verify(local, peer, request)) {
            return;
        }
        int expectedSocket = ((UdtSoConfig) this.soConfig).isMessageMode() ? UdtHandshake.MESSAGE : UdtHandshake.STREAM;
        if (request.socketType() != expectedSocket || listen.isSuspend()) {
            reject(local, peer, request);
            return;
        }
        String path = local.getAddress().getHostAddress() + "/" + peer.getAddress().getHostAddress() + ":" + peer.getPort();
        var fromPeer = this.requests.get(path);
        UdtAsyncChannel prior = fromPeer == null ? null : fromPeer.get(request.socketId());
        if (prior != null) {
            prior.reply();
            return;
        }
        if (this.sessions.size() >= 1024 || !acceptChannel(listen, local, remote)) {
            reject(local, peer, request);
            return;
        }
        var session = new UdtAsyncChannel(this.context.nextID(), this.transport.getChannel(), this.context, remote, this.soConfig, this.transport);
        if (this.sessions.putIfAbsent(session.id, session) != null) {
            return;
        }
        this.requests.compute(path, (address, existing) -> {
            var peers = existing == null ? new ConcurrentHashMap<Integer, UdtAsyncChannel>() : existing;
            peers.put(request.socketId(), session);
            return peers;
        });
        try {
            session.accept(request, listen, local, () -> remove(path, request.socketId(), session));
        } catch (IOException | RuntimeException failure) {
            remove(path, request.socketId(), session);
            session.close();
            throw failure;
        }
    }

    private void reject(InetSocketAddress local, InetSocketAddress peer, UdtHandshake request) throws IOException {
        var reply = new UdtHandshake(request.socketType(), request.socketId(), request.socketId(), request.initialSequence(), request.packetSize(), request.window(), UdtHandshake.REJECTED, request.cookie());
        this.transport.send(reply.encode(0, peer.getAddress()), local, peer);
    }

    private void remove(String address, int peer, UdtAsyncChannel session) {
        this.sessions.remove(session.id, session);
        this.requests.computeIfPresent(address, (ignored, peers) -> {
            peers.remove(peer, session);
            return peers.isEmpty() ? null : peers;
        });
    }

    @Override
    public synchronized void close() throws IOException {
        try {
            for (var session : this.sessions.values().toArray(UdtAsyncChannel[]::new)) {
                this.context.notifyChannelClose(session.getChannelId(), false);
            }
        } finally {
            this.sessions.clear();
            this.requests.clear();
            super.close();
        }
    }
}
