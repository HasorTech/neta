/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.*;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class SslPendingPlaintextTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void keyUpdateKeepsUnconsumedPlaintextOwnedUntilGracefulClose() throws Exception {
        checkPendingPlaintext("TLSv1.3", false, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forceCloseReleasesPlaintextStagedBehindKeyUpdate() throws Exception {
        checkPendingPlaintext("TLSv1.3", true, true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls12PartialWrapPreservesMessageOrderThroughGracefulClose() throws Exception {
        checkPendingPlaintext("TLSv1.2", false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls13PartialWrapPreservesMessageOrderThroughGracefulClose() throws Exception {
        checkPendingPlaintext("TLSv1.3", false, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls12ForceCloseReleasesPartiallyConsumedPlaintext() throws Exception {
        checkPendingPlaintext("TLSv1.2", true, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls13ForceCloseReleasesPartiallyConsumedPlaintext() throws Exception {
        checkPendingPlaintext("TLSv1.3", true, false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls12PlaintextSwitchFinishesPartiallyWrappedMessages() throws Exception {
        checkPlaintextSwitch("TLSv1.2", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls13PlaintextSwitchFinishesPartiallyWrappedMessages() throws Exception {
        checkPlaintextSwitch("TLSv1.3", false);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls12EngineClosureDiscardsUnencryptedTail() throws Exception {
        checkPlaintextSwitch("TLSv1.2", true);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tls13EngineClosureDiscardsUnencryptedTail() throws Exception {
        checkPlaintextSwitch("TLSv1.3", true);
    }

    private void checkPlaintextSwitch(String protocol, boolean closeEngine) throws Exception {
        NetManager manager = new NetManager();
        WireGate gate = new WireGate();
        ObservedSslDuplex tls = new ObservedSslDuplex(SoSslUtils.sslConfig(protocol));
        CountDownLatch ready = new CountDownLatch(1);
        List<ByteBuf> sources = new ArrayList<>();
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        byte[] plaintext = "after-tls".getBytes(StandardCharsets.US_ASCII);

        try (ServerSocket listener = new ServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            ProtoConfig bounded = new ProtoConfig();
            bounded.setSndSlotSize(1);
            NetChannel channel = manager.connectSync(listener.getLocalSocketAddress(), ctx -> {
                ctx.addLastEncoder("ciphertext", bounded, gate);
                ctx.addLast("tls", tls);
                ctx.addLastDecoder("ready", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        src.skipMessage(src.queueSize());
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isComplete()) {
                            ready.countDown();
                        }
                        return true;
                    }
                });
            }, TcpProvider.newConfig());
            try (Socket raw = listener.accept(); SSLSocket peer = (SSLSocket) SoSslUtils.sslContext(protocol).getSocketFactory().createSocket(raw, "localhost", listener.getLocalPort(), false)) {
                raw.setSoTimeout(5000);
                peer.setUseClientMode(false);
                peer.setEnabledProtocols(new String[] { protocol });
                peer.startHandshake();
                assertTrue(ready.await(5, TimeUnit.SECONDS));

                // Small and empty messages are followed by a message larger
                // than the staging buffer. Its uncopied tail must stay encrypted after closeSSL.
                for (int i = 0; i < 41; i++) {
                    int length = i == 40 ? 32777 : i % 3 == 0 ? 0 : 7;
                    byte[] bytes = new byte[length];
                    Arrays.fill(bytes, (byte) (i + 1));
                    ByteBuf source = ByteBuf.wrap(bytes);
                    sources.add(source);
                    expected.writeBytes(bytes);
                }
                ByteBuf afterTls = ByteBuf.wrap(plaintext);
                byte[] tlsBytes = WriteRetryTestHelper.onWorker(channel, () -> {
                    synchronized (channel) {
                        byte[] encodedBytes = expected.toByteArray();
                        gate.open = false;
                        SslContext context = channel.findProtoContext(SslContext.class);
                        SSLEngine engine = tls.engine();
                        SSLParameters parameters = engine.getSSLParameters();
                        parameters.setMaximumPacketSize(1024);
                        engine.setSSLParameters(parameters);
                        channel.sendData(sources.toArray());
                        assertTrue(gate.blocked, "TLS output did not fill the cipher queue");
                        ByteBuf last = sources.get(sources.size() - 1);
                        assertTrue(last.readableBytes() < 32777 && last.readableBytes() > 0, "large source was not partially consumed");
                        if (closeEngine) {
                            encodedBytes = Arrays.copyOf(encodedBytes, encodedBytes.length - last.readableBytes());
                            engine.closeOutbound();
                        }
                        context.closeSSL();
                        channel.sendData(afterTls);
                        assertEquals(plaintext.length, afterTls.readableBytes());
                        return encodedBytes;
                    }
                });
                gate.open = true;
                channel.flush();

                assertArrayEquals(tlsBytes, peer.getInputStream().readNBytes(tlsBytes.length));
                assertEquals(-1, peer.getInputStream().read());
                if (closeEngine) {
                    for (ByteBuf source : sources)
                        assertEquals(0, source.refCnt(), "closed TLS retained application input");
                    assertEquals(plaintext.length, afterTls.readableBytes());
                    channel.closeNow();
                    assertEquals(0, afterTls.refCnt());
                    return;
                }

                peer.shutdownOutput();

                assertArrayEquals(plaintext, raw.getInputStream().readNBytes(plaintext.length));
                assertFalse(channel.isClose());
                channel.close().get(5, TimeUnit.SECONDS);
                assertEquals(0, afterTls.refCnt());
            }
        } finally {
            gate.open = true;
            manager.shutdown();
            for (ByteBuf source : sources) {
                assertEquals(0, source.refCnt());
            }
        }
    }

    private void checkPendingPlaintext(String protocol, boolean force, boolean keyUpdate) throws Exception {
        NetManager manager = new NetManager();
        WireGate gate = new WireGate();
        ObservedSslDuplex tls = new ObservedSslDuplex(SoSslUtils.sslConfig(protocol));
        List<ByteBuf> sources = new ArrayList<>();
        CountDownLatch ready = new CountDownLatch(1);
        ByteArrayOutputStream expected = new ByteArrayOutputStream();

        try (SSLServerSocket listener = (SSLServerSocket) SoSslUtils.sslContext(protocol).getServerSocketFactory().createServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            listener.setEnabledProtocols(new String[] { protocol });
            ProtoConfig bounded = new ProtoConfig();
            bounded.setSndSlotSize(1);
            NetChannel channel = manager.connectSync(listener.getLocalSocketAddress(), ctx -> {
                ctx.addLastEncoder("ciphertext", bounded, gate);
                ctx.addLast("tls", tls);
                ctx.addLastDecoder("ready", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        src.skipMessage(src.queueSize());
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isComplete()) {
                            ready.countDown();
                        }
                        return true;
                    }
                });
            }, TcpProvider.newConfig());
            try (SSLSocket peer = (SSLSocket) listener.accept()) {
                peer.setSoTimeout(5000);
                peer.startHandshake();
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                int[] lengths = keyUpdate ? new int[] { 5, 9, 32777 } : new int[] { 2049, 5, 7, 32777, 9, 17411, 13 };
                for (int length : lengths) {
                    byte[] bytes = new byte[length];
                    for (int i = 0; i < length; i++) {
                        bytes[i] = (byte) (i * 31 + length);
                    }
                    ByteBuf source = ByteBufAllocator.DEFAULT.buffer(length, length);
                    source.writeBytes(bytes);
                    source.markWriter();
                    assertEquals(length, source.readableBytes());
                    sources.add(source);
                    expected.writeBytes(bytes);
                }
                WriteRetryTestHelper.onWorker(channel, () -> {
                    synchronized (channel) {
                        gate.open = false;
                        SSLEngine engine = tls.engine();
                        if (keyUpdate) {
                            // JSSE starts a real TLS 1.3 KeyUpdate after the initial handshake.
                            engine.beginHandshake();
                        } else {
                            // Keep the existing staging buffer, but force wrap to consume only part of it.
                            SSLParameters parameters = engine.getSSLParameters();
                            parameters.setMaximumPacketSize(1024);
                            engine.setSSLParameters(parameters);
                        }
                        channel.sendData(sources.toArray());
                        assertTrue(gate.blocked, "TLS output did not fill the cipher queue");
                        if (keyUpdate) {
                            for (ByteBuf source : sources) {
                                assertEquals(1, source.refCnt(), "unconsumed source was released");
                                assertEquals(0, source.readerIndex(), "copying was counted as encryption");
                            }
                        } else {
                            ByteBuf partial = sources.get(0);
                            assertEquals(1, partial.refCnt(), "partially consumed source was released");
                            assertTrue(partial.readableBytes() < lengths[0], "wrap did not consume application data");
                            assertTrue(partial.readableBytes() > 0, "wrap did not stop inside the first message");
                            for (int i = 1; i < sources.size(); i++) {
                                assertEquals(1, sources.get(i).refCnt(), "following source was released");
                                assertEquals(lengths[i], sources.get(i).readableBytes(), "following source was consumed early");
                            }
                        }
                    }
                    return null;
                });
                if (force) {
                    channel.closeNow();
                } else {
                    Future<?> closed = channel.close();
                    assertTrue(gate.closeAttempt.await(5, TimeUnit.SECONDS));
                    assertFalse(closed.isDone());
                    gate.open = true;

                    assertArrayEquals(expected.toByteArray(), peer.getInputStream().readNBytes(expected.size()));
                    assertEquals(-1, peer.getInputStream().read());
                    closed.get(5, TimeUnit.SECONDS);
                }
                for (ByteBuf source : sources) {
                    assertEquals(0, source.refCnt());
                }
            }
        } finally {
            gate.open = true;
            manager.shutdown();
            for (ByteBuf source : sources) {
                assertEquals(0, source.refCnt());
            }
        }
    }

    private static final class ObservedSslDuplex extends SslDuplex {
        private final    SslConfig config;
        private volatile SSLEngine engine;

        private ObservedSslDuplex(SslConfig config) {
            super(config);
            this.config = config;
        }

        @Override
        public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Exception {
            SoChannel<?> channel = context.getChannel();
            JdkSslContext ssl = new JdkSslContext(channel, name, context, this.config, channel.isClient()) {
                @Override
                protected SSLEngine configSslEngine(SSLContext sslContext, SSLEngine engine) {
                    SSLEngine configured = super.configSslEngine(sslContext, engine);
                    ObservedSslDuplex.this.engine = configured;
                    return configured;
                }
            };
            context.context(SslContext.class, ssl);
        }

        private SSLEngine engine() {
            SSLEngine observed = this.engine;
            assertNotNull(observed, "the TLS handshake did not initialize the engine");
            return observed;
        }
    }

    private static final class WireGate implements ProtoHandler<ByteBuf, ByteBuf> {
        private volatile boolean        open         = true;
        private          boolean        blocked;
        private final    CountDownLatch closeAttempt = new CountDownLatch(1);

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            if (this.open) {
                while (src.hasMore() && dst.hasSlot()) {
                    assertTrue(dst.offerMessage(src.takeMessage()));
                }
            } else if (src.hasMore()) {
                this.blocked = true;
                if (context.getChannel().isClose()) {
                    this.closeAttempt.countDown();
                }
            }
            return ProtoStatus.Next;
        }
    }
}
