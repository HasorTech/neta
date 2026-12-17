package net.hasor.neta.channel.transport.udt.real;
import java.io.ByteArrayOutputStream;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;

/** Direct IPv6 peer for the address family unsupported by SocketUDT. */
final class UdtIpv6Peer {
    static void exchange(String role, int port, String[] args) throws Exception {
        var manager = new NetManager(new NetConfig());
        try {
            var bytes = new ByteArrayOutputStream();
            var request = new CompletableFuture<byte[]>();
            ProtoInitializer pipeline = ctx -> ctx.<ByteBuf, ByteBuf>nextDecoder((context, src, dst) -> {
                while (src.hasMore()) {
                    ByteBuf buf = src.takeMessage();
                    try {
                        bytes.writeBytes(buf.asByteArray());
                    } finally {
                        buf.release();
                    }
                }
                if (bytes.size() >= 16384)
                    request.complete(bytes.toByteArray());
                return ProtoStatus.Next;
            });
            var config = new UdtSoConfig();
            NetChannel channel;
            if (role.equals("server6")) {
                var accepted = new CompletableFuture<NetChannel>();
                var listen = manager.bind(loopback(port), pipeline, config);
                listen.onAccept(link -> accepted.complete((NetChannel) link));
                System.out.println(listen.getListenPort());
                channel = accepted.get(8, TimeUnit.SECONDS);
            } else {
                if (role.equals("rendezvous6")) {
                    try (var reservation = new DatagramSocket(loopback(0))) {
                        config.setRendezvousAddress(loopback(reservation.getLocalPort()));
                    }
                    port = Integer.parseInt(args[2]);
                }
                var session = manager.connectAsync(loopback(port), pipeline, config);
                if (role.equals("rendezvous6"))
                    System.out.println(config.getRendezvousAddress().getPort());
                channel = session.get(8, TimeUnit.SECONDS);
            }
            if (!Arrays.equals(request.get(15, TimeUnit.SECONDS), Udt4JavaPeer.payload(16384, 73))) {
                throw new AssertionError("Unexpected IPv6 stream bytes");
            }
            channel.sendData(ByteBuf.wrap(Udt4JavaPeer.payload(32768, 84))).get(15, TimeUnit.SECONDS);
            if (System.in.read() != 1)
                throw new AssertionError("Exchange did not complete");
        } finally {
            manager.shutdown();
        }
    }

    private static InetSocketAddress loopback(int port) {
        return new InetSocketAddress("::1", port);
    }
}
