package net.hasor.neta.channel.transport.udt.real;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.udt.nio.NioUdtProvider;
import io.netty.util.concurrent.DefaultThreadFactory;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.udt.UdtMessage;
import net.hasor.neta.channel.transport.udt.UdtSoConfig;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@SuppressWarnings("deprecation") // The Netty UDT transport is the interoperability peer.
@Timeout(40)
@EnabledIf(value = "com.barchart.udt.lib.PluginPropsUDT#isSupportedPlatform", disabledReason = "Barchart UDT has no native peer for this OS and architecture")
class UdtNettyInteropTest {
    private static final int WAIT_SECONDS = 8;

    @BeforeAll
    static void configurePeer() {
        Udt4JavaPeer.configureLibraryLocation();
    }

    @Test
    void netaStreamClientAndNettyServer() throws Exception {
        exchange(true, false);
    }

    @Test
    void nettyStreamClientAndNetaServer() throws Exception {
        exchange(false, false);
    }

    @Test
    void netaMessageClientAndNettyServer() throws Exception {
        exchange(true, true);
    }

    @Test
    void nettyMessageClientAndNetaServer() throws Exception {
        exchange(false, true);
    }

    private void exchange(boolean netaClient, boolean messageMode) throws Exception {
        var config = new UdtSoConfig();
        if (messageMode) {
            config.setMessageMode(true);
        }

        var netaInbox = new LinkedBlockingQueue<byte[]>();
        var nettyInbox = new LinkedBlockingQueue<byte[]>();
        var ready = new CompletableFuture<Channel>();
        var handler = new SimpleChannelInboundHandler<Object>() {
            @Override
            public void channelActive(ChannelHandlerContext ctx) {
                ready.complete(ctx.channel());
                ctx.fireChannelActive();
            }

            @Override
            protected void channelRead0(ChannelHandlerContext ctx, Object message) {
                io.netty.buffer.ByteBuf body = messageMode ? ((io.netty.channel.udt.UdtMessage) message).content() : (io.netty.buffer.ByteBuf) message;
                byte[] bytes = new byte[body.readableBytes()];
                body.readBytes(bytes);
                nettyInbox.add(bytes);
            }

            @Override
            public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                ready.completeExceptionally(cause);
                ctx.close();
            }
        };
        var initializer = ProtoHelper.object().nextDecoder((ctx, src, dst) -> {
            while (src.hasMore()) {
                Object message = src.takeMessage();
                ByteBuf body = messageMode ? ((UdtMessage) message).getByteBuf() : (ByteBuf) message;
                try {
                    byte[] bytes = new byte[body.readableBytes()];
                    body.readBytes(bytes);
                    netaInbox.add(bytes);
                } finally {
                    body.release();
                }
            }
            return ProtoStatus.Next;
        }).build();

        var group = new NioEventLoopGroup(1, new DefaultThreadFactory("netty-udt-peer"), messageMode ? NioUdtProvider.MESSAGE_PROVIDER : NioUdtProvider.BYTE_PROVIDER);
        var manager = new NetManager(new NetConfig());
        try {
            var loopback = new InetSocketAddress("127.0.0.1", 0);
            NetChannel neta;
            if (netaClient) {
                var listener = new ServerBootstrap().group(group).channelFactory(messageMode ? NioUdtProvider.MESSAGE_ACCEPTOR : NioUdtProvider.BYTE_ACCEPTOR).childHandler(handler).bind(loopback);
                listener.get(WAIT_SECONDS, TimeUnit.SECONDS);
                neta = manager.connectAsync(listener.channel().localAddress(), initializer, config).get(WAIT_SECONDS, TimeUnit.SECONDS);
            } else {
                var accepted = new CompletableFuture<NetChannel>();
                var listener = manager.bind(loopback, initializer, config);
                listener.onAccept(channel -> accepted.complete((NetChannel) channel));
                new Bootstrap().group(group).channelFactory(messageMode ? NioUdtProvider.MESSAGE_CONNECTOR : NioUdtProvider.BYTE_CONNECTOR).handler(handler).connect("127.0.0.1", listener.getListenPort()).get(WAIT_SECONDS, TimeUnit.SECONDS);
                neta = accepted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            }
            Channel netty = ready.get(WAIT_SECONDS, TimeUnit.SECONDS);
            var fromNeta = List.of(payload(16384, 73), payload(23, 74));
            var fromNetty = List.of(payload(32768, 84), payload(31, 85));
            for (int i = 0; i < fromNeta.size(); i++) {
                ByteBuf request = ByteBuf.wrap(fromNeta.get(i));
                var response = Unpooled.wrappedBuffer(fromNetty.get(i));
                var netaWrite = neta.sendData(messageMode ? UdtMessage.of(request, true) : request);
                var nettyWrite = netty.writeAndFlush(messageMode ? new io.netty.channel.udt.UdtMessage(response) : response);
                netaWrite.get(WAIT_SECONDS, TimeUnit.SECONDS);
                nettyWrite.get(WAIT_SECONDS, TimeUnit.SECONDS);
            }
            verifyReceived(nettyInbox, fromNeta, messageMode, "Netty");
            verifyReceived(netaInbox, fromNetty, messageMode, "Neta");
        } finally {
            try {
                group.shutdownGracefully(0, WAIT_SECONDS, TimeUnit.SECONDS).get(WAIT_SECONDS, TimeUnit.SECONDS);
            } finally {
                manager.shutdown();
            }
        }
    }

    private static void verifyReceived(BlockingQueue<byte[]> inbox, List<byte[]> expected, boolean messageMode, String receiver) throws InterruptedException {
        if (messageMode) {
            for (byte[] message : expected) {
                assertArrayEquals(message, inbox.poll(WAIT_SECONDS, TimeUnit.SECONDS), receiver + " message boundary and payload");
            }
        } else {
            int size = expected.stream().mapToInt(bytes -> bytes.length).sum();
            var actual = new ByteArrayOutputStream(size);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            while (actual.size() < size) {
                byte[] part = inbox.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                assertNotNull(part, receiver + " stream bytes");
                actual.writeBytes(part);
            }
            var combined = new ByteArrayOutputStream(size);
            expected.forEach(combined::writeBytes);
            assertArrayEquals(combined.toByteArray(), actual.toByteArray(), receiver + " stream payload");
        }
    }

    private static byte[] payload(int size, int seed) {
        byte[] result = new byte[size];
        new Random(seed).nextBytes(result);
        return result;
    }
}
