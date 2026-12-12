/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl.tcp;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.ssl.SoSslUtils;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslProtocol;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "protocol={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("protocols")
public class TcpSslLargeWriteTest {
    public static Collection<Object[]> protocols() {
        return Arrays.asList(new Object[] { SslProtocol.TLS_v1_2 }, new Object[] { SslProtocol.TLS_v1_3 });
    }

    private final String protocol;

    public TcpSslLargeWriteTest(String protocol) {
        this.protocol = protocol;
    }

    @Test
    public void oneLargeWriteDrainsWithoutAnotherFlushOrInboundMessage() throws Exception {
        NetManager neta = new NetManager();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        CountDownLatch ready = new CountDownLatch(1);

        try (SSLServerSocket listener = (SSLServerSocket) SoSslUtils.sslContext(this.protocol).getServerSocketFactory().createServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            listener.setEnabledProtocols(new String[] { this.protocol });
            NetChannel channel = neta.connectSync(new InetSocketAddress("127.0.0.1", listener.getLocalPort()), ctx -> {
                ctx.addLast("ssl", new SslDuplex(SoSslUtils.sslConfig(this.protocol)));
                ctx.addLastDecoder("handshake", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            dst.offerMessage(src.takeMessage());
                        }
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
            channel.subscribe(data -> !data.isSuccess(), SubscribeMode.SYNC, data -> errors.add(data.getError()));
            try (SSLSocket peer = (SSLSocket) listener.accept()) {
                peer.setSoTimeout(5000);
                peer.startHandshake();

                assertEquals(this.protocol, peer.getSession().getProtocol());
                assertTrue(ready.await(5, TimeUnit.SECONDS), "handshake missing: " + errors);
                for (int size : new int[] { 17001, 65537, 262147 }) {
                    byte[] payload = new byte[size];
                    for (int i = 0; i < payload.length; i++) {
                        payload[i] = (byte) (i * 31 + i / 257);
                    }
                    net.hasor.cobble.concurrent.future.Future<?> write = channel.sendData(ByteBuf.wrap(payload));
                    assertArrayEquals(payload, peer.getInputStream().readNBytes(size), "size=" + size + " errors=" + errors);
                    write.get(5, TimeUnit.SECONDS);
                }
                assertTrue(errors.isEmpty(), errors.toString());
            }
        } finally {
            neta.shutdown();
        }
    }
}
