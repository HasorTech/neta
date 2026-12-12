/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "{0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class SslCrossDirectionRecoveryTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { "TLSv1.2" }, { "TLSv1.3" } });
    }

    private final String protocol;

    public SslCrossDirectionRecoveryTest(String protocol) {
        this.protocol = protocol;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void outputRecoveryResumesInputWithoutAnotherPeerWrite() throws Exception {
        NetManager manager = new NetManager();
        WireGate gate = new WireGate();
        CountDownLatch ready = new CountDownLatch(1);
        CountDownLatch receiveBlocked = new CountDownLatch(1);
        CountDownLatch received = new CountDownLatch(1);

        try (SSLServerSocket listener = (SSLServerSocket) SoSslUtils.sslContext(protocol).getServerSocketFactory().createServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            listener.setEnabledProtocols(new String[] { protocol });
            ProtoConfig bounded = new ProtoConfig();
            bounded.setSndSlotSize(1);
            NetChannel channel = manager.connectSync(listener.getLocalSocketAddress(), stack -> {
                stack.addLastEncoder("ciphertext", bounded, gate);
                stack.addLast("tls", new SslDuplex(SoSslUtils.sslConfig(protocol)) {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) throws java.io.IOException {
                        if (isRcv && rcvUp.hasMore() && !sndDown.hasSlot()) {
                            receiveBlocked.countDown();
                        }
                        return super.onMessage(context, isRcv, rcvUp, rcvDown, sndUp, sndDown);
                    }
                });
                stack.addLastDecoder("application", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SslHandshakeEvent && ((SslHandshakeEvent) event.getData()).isComplete()) {
                            ready.countDown();
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        while (src.hasMore()) {
                            ByteBuf bytes = src.peekMessage();
                            while (bytes.readableBytes() > 0) {
                                assertEquals(42, bytes.readByte());
                                received.countDown();
                            }
                            src.skipMessage(1);
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            try (SSLSocket peer = (SSLSocket) listener.accept()) {
                peer.setSoTimeout(5000);
                peer.startHandshake();
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                synchronized (channel) {
                    gate.open = false;
                    ByteBuf bytes = ByteBufAllocator.DEFAULT.buffer(1, 1);
                    bytes.writeByte((byte) 7);
                    bytes.markWriter();
                    channel.sendData(bytes);
                }
                assertTrue(gate.blocked.await(5, TimeUnit.SECONDS));
                peer.getOutputStream().write(42);
                peer.getOutputStream().flush();
                assertTrue(receiveBlocked.await(5, TimeUnit.SECONDS), "receive did not reach the full cipher queue");
                gate.open = true;
                channel.sendData(ByteBuf.EMPTY);

                assertEquals(7, peer.getInputStream().read());
                assertTrue(received.await(5, TimeUnit.SECONDS), "send recovery left receive asleep");
            }
        } finally {
            gate.open = true;
            manager.shutdown();
        }
    }

    private static final class WireGate implements ProtoHandler<ByteBuf, ByteBuf> {
        private volatile boolean        open    = true;
        private final    CountDownLatch blocked = new CountDownLatch(1);

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
            if (open) {
                while (src.hasMore() && dst.hasSlot())
                    assertTrue(dst.offerMessage(src.takeMessage()));
            } else if (src.hasMore()) {
                blocked.countDown();
            }
            return ProtoStatus.Next;
        }
    }
}
