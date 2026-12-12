/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

/** Generic TLS controls: HTTP/2 restrictions must not become a global renegotiation ban. */
@ParameterizedClass(name = "netaServer={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("modes")
public class SslRenegotiationInteropTest {
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean netaServer;
    private final boolean oneSlot;

    public SslRenegotiationInteropTest(boolean netaServer, boolean oneSlot) {
        this.netaServer = netaServer;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 25000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void permittedRenegotiationCompletesAndKeepsApplicationTraffic() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.awaitHandshake(SslHandshakePhaseEnum.START, true);
            endpoint.awaitHandshake(SslHandshakePhaseEnum.COMPLETE, true);
            endpoint.echo(1);
            for (int i = 2; i <= 3; i++) {
                endpoint.peer.startHandshake();
                endpoint.echo(i);
                endpoint.awaitHandshake(SslHandshakePhaseEnum.START, false);
                SslContext ready = endpoint.awaitHandshake(SslHandshakePhaseEnum.COMPLETE, false).context();
                assertTrue(ready.isReady());
                if (!netaServer) {
                    assertTrue(ready.getPeerCertificates().length > 0);
                }
            }

            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
            assertTrue(endpoint.handshakes.isEmpty());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void restartObserverCanCloseBeforeHandshakeContinues() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.awaitHandshake(SslHandshakePhaseEnum.START, true);
            endpoint.awaitHandshake(SslHandshakePhaseEnum.COMPLETE, true);
            endpoint.echo(1);
            try {
                endpoint.peer.startHandshake();
                assertEquals(-1, endpoint.peer.getInputStream().read());
            } catch (javax.net.ssl.SSLException expected) {
                // The peer can observe abrupt TLS closure instead of orderly EOF.
            }
            endpoint.awaitHandshake(SslHandshakePhaseEnum.START, false);

            assertTrue(endpoint.handshakes.isEmpty());
            assertTrue(endpoint.channel.isClose());
            assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
        }
    }

    private final class Endpoint implements AutoCloseable {
        private final    NetManager                             manager    = new NetManager();
        private final    InteropTls                             tls        = new InteropTls();
        private final    LinkedBlockingQueue<SslHandshakeEvent> handshakes = new LinkedBlockingQueue<>();
        private final    Queue<Throwable>                       errors     = new ConcurrentLinkedQueue<>();
        private final    boolean                                closeOnRestart;
        private          SSLServerSocket                        listener;
        private final    SSLSocket                              peer;
        private volatile NetChannel                             channel;

        private Endpoint(boolean closeOnRestart) throws Exception {
            this.closeOnRestart = closeOnRestart;
            try {
                if (netaServer) {
                    NetListen neta = manager.bind(new InetSocketAddress("127.0.0.1", 0), this::initialize, TcpProvider.newConfig());
                    peer = (SSLSocket) tls.clientContext.getSocketFactory().createSocket("localhost", neta.getListenPort());
                } else {
                    listener = (SSLServerSocket) tls.serverContext.getServerSocketFactory().createServerSocket();
                    listener.bind(new InetSocketAddress("127.0.0.1", 0));
                    listener.setSoTimeout(5000);
                    listener.setEnabledProtocols(new String[] { "TLSv1.2" });
                    manager.connectSync(listener.getLocalSocketAddress(), this::initialize, TcpProvider.newConfig());
                    peer = (SSLSocket) listener.accept();
                }
                peer.setSoTimeout(5000);
                SSLParameters parameters = peer.getSSLParameters();
                parameters.setProtocols(new String[] { "TLSv1.2" });
                if (netaServer) {
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                }
                peer.setSSLParameters(parameters);
                peer.startHandshake();
                assertEquals("TLSv1.2", peer.getSession().getProtocol());
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        private void initialize(ProtoBuildContext stack) {
            channel = (NetChannel) stack.getChannel();
            stack.getChannel().subscribe(payload -> payload.getError() != null, SubscribeMode.SYNC, payload -> errors.add(payload.getError()));
            SslConfig config = tls.netaConfig(netaServer);
            config.setProtocols(new String[] { "TLSv1.2" });
            if (!netaServer) {
                config.setPeerHost("localhost");
                config.setEndpointAlgorithm("HTTPS");
            }
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            stack.addLast("tls", limits, new SslDuplex(config));
            stack.addLastDecoder("echo", limits, new ProtoHandler<ByteBuf, ByteBuf>() {
                @Override
                public boolean onEvent(ProtoContext context, SoEvent event) {
                    if (event.getData() instanceof SslHandshakeEvent handshake) {
                        try {
                            assertEquals(SslHandshakeEvent.class, event.getEventType());
                            if (handshake.isStart()) {
                                assertFalse(handshake.context().isReady());
                                assertThrows(SSLPeerUnverifiedException.class, handshake.context()::getPeerCertificates);
                            } else {
                                assertTrue(handshake.context().isReady());
                            }
                        } catch (Throwable error) {
                            errors.add(error);
                        }
                        if (closeOnRestart && handshake.isStart() && !handshake.isInitial()) {
                            context.getChannel().closeNow();
                        }
                        handshakes.add(handshake);
                    }
                    return true;
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                    while (src.hasMore())
                        context.sendData(src.takeMessage());
                    return ProtoStatus.Next;
                }
            });
        }

        private SslHandshakeEvent awaitHandshake(SslHandshakePhaseEnum phase, boolean initial) throws InterruptedException {
            SslHandshakeEvent event = handshakes.poll(5, TimeUnit.SECONDS);
            assertNotNull(event, "missing handshake phase " + phase);
            assertEquals(phase, event.getPhase());
            assertEquals(initial, event.isInitial());
            return event;
        }

        private void echo(int value) throws Exception {
            byte[] bytes = new byte[] { (byte) value, 11, 23, 42 };
            peer.getOutputStream().write(bytes);
            peer.getOutputStream().flush();
            assertArrayEquals(bytes, peer.getInputStream().readNBytes(bytes.length));
        }

        @Override
        public void close() throws Exception {
            try {
                if (peer != null) {
                    peer.close();
                }
            } finally {
                try {
                    if (listener != null) {
                        listener.close();
                    }
                } finally {
                    manager.shutdown();
                }
            }
        }
    }
}
