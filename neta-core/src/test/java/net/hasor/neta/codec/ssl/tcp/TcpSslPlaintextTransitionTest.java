/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl.tcp;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.ssl.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "{0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("protocols")
public class TcpSslPlaintextTransitionTest {
    public static Collection<Object[]> protocols() {
        return Arrays.asList(new Object[] { SslProtocol.TLS_v1_2 }, new Object[] { SslProtocol.TLS_v1_3 });
    }

    private final String protocol;

    public TcpSslPlaintextTransitionTest(String protocol) {
        this.protocol = protocol;
    }

    @Test
    public void explicitPlaintextSwitchWaitsForBothClosureAlerts() throws Exception {
        verifyTransition(false);
    }

    @Test
    public void externalCloseSerializesWithChannelPipeline() throws Exception {
        verifyTransition(true);
    }

    private void verifyTransition(boolean contended) throws Exception {
        NetManager neta = new NetManager();
        CountDownLatch ready = new CountDownLatch(1);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();

        try (ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            NetChannel channel = neta.connectSync(new InetSocketAddress("127.0.0.1", listener.getLocalPort()), ctx -> {
                ctx.addLast("ssl", new SslDuplex(SoSslUtils.sslConfig(this.protocol)));
                ctx.addLastDecoder("application", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        while (src.hasMore()) {
                            ByteBuf data = src.takeMessage();
                            try {
                                received.offer(data.getString(0, data.readableBytes(), StandardCharsets.US_ASCII));
                            } finally {
                                data.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getEventType() == SslHandshakeEvent.class && ((SslHandshakeEvent) event.getData()).isComplete()) {
                            ready.countDown();
                        }
                        return true;
                    }
                });
            }, TcpProvider.newConfig());
            try (Socket raw = listener.accept(); SSLSocket peer = (SSLSocket) SoSslUtils.sslContext(this.protocol).getSocketFactory().createSocket(raw, "localhost", listener.getLocalPort(), false)) {
                raw.setSoTimeout(5000);
                peer.setUseClientMode(false);
                peer.setEnabledProtocols(new String[] { this.protocol });
                peer.startHandshake();
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                InputStream tlsInput = peer.getInputStream();
                channel.sendData(ByteBuf.wrap("encrypted".getBytes(StandardCharsets.US_ASCII))).get(5, TimeUnit.SECONDS);
                assertEquals("encrypted", new String(tlsInput.readNBytes(9), StandardCharsets.US_ASCII));

                SslContext context = channel.findProtoContext(SslContext.class);
                if (contended) {
                    closeWhilePipelineOwned(channel, context);
                } else {
                    context.closeSSL();
                }
                channel.sendData(ByteBuf.wrap("plaintext".getBytes(StandardCharsets.US_ASCII))).get(5, TimeUnit.SECONDS);
                assertEquals(-1, tlsInput.read());
                peer.shutdownOutput();

                assertFalse(raw.isOutputShutdown());
                assertEquals("plaintext", new String(raw.getInputStream().readNBytes(9), StandardCharsets.US_ASCII));
                raw.getOutputStream().write("reply".getBytes(StandardCharsets.US_ASCII));
                raw.getOutputStream().flush();
                StringBuilder reply = new StringBuilder();
                while (reply.length() < 5) {
                    String part = received.poll(5, TimeUnit.SECONDS);
                    assertNotNull(part, "plaintext reply not received");
                    reply.append(part);
                }

                assertEquals("reply", reply.toString());
                assertFalse(channel.isClose());
                assertFalse(channel.findProtoContext(SslContext.class).isReady());
                channel.close().get(5, TimeUnit.SECONDS);
            }
        } finally {
            neta.shutdown();
        }
    }

    private static void closeWhilePipelineOwned(NetChannel channel, SslContext context) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread closer = new Thread(() -> {
            try {
                context.closeSSL();
            } catch (Throwable e) {
                failure.set(e);
            }
        }, "tls-external-close");

        try {
            // NetChannel serializes protocol invocations on this monitor.
            synchronized (channel) {
                closer.start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                boolean blocked = false;

                while (System.nanoTime() < deadline) {
                    ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(closer.getId());
                    if (info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == Thread.currentThread().getId()) {
                        blocked = true;
                        break;
                    }

                    Thread.sleep(1);
                }

                assertTrue(blocked, "close did not wait for the pipeline owner: " + failure.get());
                assertTrue(context.isReady(), "TLS state changed outside the channel's serialized pipeline");
            }
        } finally {
            closer.join(5000);
        }

        assertFalse(closer.isAlive(), "close thread did not finish");
        assertNull(failure.get());
    }
}
