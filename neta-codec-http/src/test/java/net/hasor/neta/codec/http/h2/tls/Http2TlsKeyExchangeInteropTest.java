/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.tls;
import java.io.*;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDecoder;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2FrameEncoder;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.tls.*;
import org.bouncycastle.tls.crypto.TlsCertificate;
import org.bouncycastle.tls.crypto.TlsCryptoParameters;
import org.bouncycastle.tls.crypto.TlsDHConfig;
import org.bouncycastle.tls.crypto.TlsECConfig;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaDefaultTlsCredentialedSigner;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaTlsCrypto;
import org.bouncycastle.tls.crypto.impl.jcajce.JcaTlsCryptoProvider;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.hpack.HpackDecoder;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "group={0},server={1},split={2},oneSlot={3}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2TlsKeyExchangeInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (int group : new int[] { NamedGroup.ffdhe2048, NamedGroup.ffdhe3072, NamedGroup.ffdhe4096, NamedGroup.secp256r1 }) {
            for (boolean server : new boolean[] { false, true }) {
                for (boolean split : new boolean[] { false, true }) {
                    for (boolean oneSlot : new boolean[] { false, true })
                        cases.add(new Object[] { group, server, split, oneSlot });
                }
            }
        }

        return cases;
    }

    private static final byte[]  PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    private final        int     group;
    private final        boolean server;
    private final        boolean split;
    private final        boolean oneSlot;

    public Http2TlsKeyExchangeInteropTest(int group, boolean server, boolean split, boolean oneSlot) {
        this.group = group;
        this.server = server;
        this.split = split;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void negotiatedGroupServesRequestsAndSuccessorsWithoutTlsCompression() throws Exception {
        try (Exchange exchange = new Exchange()) {
            InputStream input = exchange.protocol.getInputStream();
            OutputStream output = exchange.protocol.getOutputStream();
            if (server) {
                output.write(PREFACE);
            } else {
                assertArrayEquals(PREFACE, read(input, PREFACE.length));
            }
            writeFrame(output, 4, 0, 0, new byte[0]);
            HpackEncoder encoder = new HpackEncoder();
            HpackDecoder decoder = new HpackDecoder(4096, 8192);

            for (int stream : new int[] { 1, 3 }) {
                String path = "/" + NamedGroup.getName(group) + "/" + stream;
                if (server) {
                    ByteBuffer block = ByteBuffer.allocate(4096);
                    encoder.encode(block, new MetaData.Request("GET", new HttpURI("https://localhost" + path), org.eclipse.jetty.http.HttpVersion.HTTP_2, new HttpFields()));
                    writeFrame(output, 1, 5, stream, Arrays.copyOf(block.array(), block.position()));
                    MetaData.Response response = (MetaData.Response) readHeaders(input, output, decoder, stream);
                    assertEquals(200, response.getStatus());
                } else {
                    exchange.send(stream, path);
                    MetaData.Request request = (MetaData.Request) readHeaders(input, output, decoder, stream);
                    assertEquals("GET", request.getMethod());
                    assertEquals(path, request.getURI().getPath());
                    ByteBuffer block = ByteBuffer.allocate(4096);
                    encoder.encode(block, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, new HttpFields(), 0));
                    writeFrame(output, 1, 5, stream, Arrays.copyOf(block.array(), block.position()));
                }
                assertEquals(server ? path : stream + ":200", exchange.received.poll(5, TimeUnit.SECONDS));
            }

            assertEquals(1, exchange.groupObservations.get(), "Actual key-exchange parameters must be observed once");
            assertTrue(exchange.errors.isEmpty(), exchange.errors.toString());
            ProtoContext application = exchange.application.get(5, TimeUnit.SECONDS);
            assertTrue(application.context(SslContext.class).isReady());
            assertEquals("TLSv1.2", application.context(SslContext.class).getProtocol());
            assertFalse(application.getChannel().isClose());
        }

        if (elliptic()) {
            verifyDefaultCipherRejection();
        }
    }

    private void verifyDefaultCipherRejection() throws Exception {
        try (Exchange exchange = new Exchange(true)) {
            assertEquals(-1, exchange.protocol.getInputStream().read(), "HTTP/2 must not start on the default CBC cipher");
            assertTrue(waitUntil(() -> exchange.errors.stream().anyMatch(failure -> StringUtils.contains(failure.getMessage(), "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA")), 3000), exchange.errors.toString());
            assertTrue(exchange.received.isEmpty());
            assertEquals(1, exchange.groupObservations.get());
        }
    }

    private boolean elliptic() {
        return group == NamedGroup.secp256r1;
    }

    private int cipher() {
        return elliptic() ? CipherSuite.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 : CipherSuite.TLS_DHE_RSA_WITH_AES_128_GCM_SHA256;
    }

    private static Vector<ProtocolName> h2() {
        Vector<ProtocolName> values = new Vector<>();
        values.add(ProtocolName.HTTP_2_TLS);
        return values;
    }

    private void assertNegotiated(SecurityParameters parameters, int expectedCipher) {
        assertEquals(ProtocolVersion.TLSv12, parameters.getNegotiatedVersion());
        assertEquals(expectedCipher, parameters.getCipherSuite());
        assertEquals(ProtocolName.HTTP_2_TLS, parameters.getApplicationProtocol());
        assertEquals(CompressionMethod._null, parameters.getCompressionAlgorithm());
    }

    private final class Exchange implements AutoCloseable {
        private final NetManager                      manager           = new NetManager();
        private final InteropTls                      tls               = new InteropTls();
        private final CompletableFuture<ProtoContext> application       = new CompletableFuture<>();
        private final LinkedBlockingQueue<String>     received          = new LinkedBlockingQueue<>();
        private final Queue<Throwable>                errors            = new ConcurrentLinkedQueue<>();
        private final AtomicInteger                   groupObservations = new AtomicInteger();
        private final Socket                          socket;
        private       ServerSocket                    listener;
        private final TlsProtocol                     protocol;

        private final boolean defaultCbc;

        private Exchange() throws Exception {
            this(false);
        }

        private Exchange(boolean defaultCbc) throws Exception {
            this.defaultCbc = defaultCbc;
            int expectedCipher = defaultCbc ? CipherSuite.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA : cipher();
            try {
                JcaTlsCrypto crypto = new JcaTlsCryptoProvider().setProvider(new BouncyCastleProvider()).create(new SecureRandom());
                X509Certificate cert;
                PrivateKey key;
                try (InputStream input = getClass().getResourceAsStream("/ssl/interop-localhost.key")) {
                    key = SslUtils.toPrivateKey(input, null);
                }
                try (InputStream input = getClass().getResourceAsStream("/ssl/interop-localhost.crt")) {
                    cert = SslUtils.toX509Certificates(input)[0];
                }
                if (server) {
                    NetListen bound = manager.bind(new InetSocketAddress("127.0.0.1", 0), this::initialize, TcpProvider.newConfig());
                    socket = new Socket("127.0.0.1", bound.getListenPort());
                    socket.setSoTimeout(5000);
                    TlsClientProtocol peer = new TlsClientProtocol(socket.getInputStream(), socket.getOutputStream()) {
                        @Override
                        protected void handleHandshakeMessage(short type, HandshakeMessageInput message) throws IOException {
                            if (type == HandshakeType.server_key_exchange) {
                                // Inspect a copy; the independent engine still verifies the signed original.
                                ByteArrayInputStream copy = new ByteArrayInputStream(message.readAllBytes());
                                message.reset();
                                message.skipNBytes(message.available() - copy.available());
                                int selected = elliptic() ? TlsECCUtils.receiveECDHConfig(getContext(), copy).getNamedGroup() : TlsDHUtils.receiveDHConfig(getContext(), tlsClient.getDHGroupVerifier(), copy).getNamedGroup();
                                assertEquals(group, selected);
                                groupObservations.incrementAndGet();
                            }
                            super.handleHandshakeMessage(type, message);
                        }
                    };
                    protocol = peer;
                    peer.connect(new DefaultTlsClient(crypto) {
                        @Override
                        public ProtocolVersion[] getProtocolVersions() {
                            return new ProtocolVersion[] { ProtocolVersion.TLSv12 };
                        }

                        @Override
                        protected int[] getSupportedCipherSuites() {
                            return new int[] { expectedCipher };
                        }

                        @Override
                        protected Vector<ProtocolName> getProtocolNames() {
                            return h2();
                        }

                        @Override
                        protected Vector<Integer> getSupportedGroups(Vector roles) {
                            Vector<Integer> groups = new Vector<>();
                            groups.add(group);
                            return groups;
                        }

                        @Override
                        public TlsAuthentication getAuthentication() {
                            return new TlsAuthentication() {
                                @Override
                                public void notifyServerCertificate(TlsServerCertificate certificate) throws IOException {
                                    try {
                                        assertArrayEquals(cert.getEncoded(), certificate.getCertificate().getCertificateAt(0).getEncoded());
                                    } catch (java.security.cert.CertificateEncodingException e) {
                                        throw new IOException(e);
                                    }
                                }

                                @Override
                                public TlsCredentials getClientCredentials(CertificateRequest request) {
                                    return null;
                                }
                            };
                        }

                        @Override
                        public void notifyHandshakeComplete() throws IOException {
                            super.notifyHandshakeComplete();
                            assertNegotiated(context.getSecurityParametersConnection(), expectedCipher);
                        }
                    });
                } else {
                    listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                    listener.setSoTimeout(5000);
                    manager.connectSync(new InetSocketAddress("localhost", listener.getLocalPort()), this::initialize, TcpProvider.newConfig());
                    socket = listener.accept();
                    socket.setSoTimeout(5000);
                    org.bouncycastle.tls.Certificate chain = new org.bouncycastle.tls.Certificate(new TlsCertificate[] { crypto.createCertificate(cert.getEncoded()) });
                    TlsServerProtocol peer = new TlsServerProtocol(socket.getInputStream(), socket.getOutputStream());
                    protocol = peer;
                    peer.accept(new DefaultTlsServer(crypto) {
                        @Override
                        public ProtocolVersion[] getProtocolVersions() {
                            return new ProtocolVersion[] { ProtocolVersion.TLSv12 };
                        }

                        @Override
                        protected int[] getSupportedCipherSuites() {
                            return new int[] { expectedCipher };
                        }

                        @Override
                        protected Vector<ProtocolName> getProtocolNames() {
                            return h2();
                        }

                        @Override
                        public TlsDHConfig getDHConfig() {
                            assertFalse(elliptic());
                            groupObservations.incrementAndGet();
                            return new TlsDHConfig(group, false);
                        }

                        @Override
                        public TlsECConfig getECDHConfig() {
                            assertTrue(elliptic());
                            groupObservations.incrementAndGet();
                            return new TlsECConfig(group);
                        }

                        @Override
                        protected TlsCredentialedSigner getRSASignerCredentials() {
                            return new JcaDefaultTlsCredentialedSigner(new TlsCryptoParameters(context), crypto, key, chain, new SignatureAndHashAlgorithm(HashAlgorithm.sha256, SignatureAlgorithm.rsa));
                        }

                        @Override
                        public void notifyHandshakeComplete() throws IOException {
                            super.notifyHandshakeComplete();
                            assertNegotiated(context.getSecurityParametersConnection(), expectedCipher);
                        }
                    });
                }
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
            SslConfig ssl = tls.netaConfig(server, "h2");
            ssl.setProtocols(new String[] { "TLSv1.2" });
            if (!this.defaultCbc) {
                ssl.setCiphers(new String[] { elliptic() ? "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" : "TLS_DHE_RSA_WITH_AES_128_GCM_SHA256" });
            }
            if (!server) {
                ssl.setPeerHost("localhost");
                ssl.setEndpointAlgorithm("HTTPS");
            }
            ProtoConfig limits = new ProtoConfig();
            if (oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            stack.getChannel().subscribe(event -> event.getError() != null, SubscribeMode.SYNC, event -> errors.add(event.getError()));
            stack.addLast("ssl", limits, new SslDuplex(ssl));
            if (split) {
                stack.addLastDecoder("frame-in", limits, new Http2FrameDecoder(server));
                stack.addLastEncoder("frame-out", limits, new Http2FrameEncoder());
            } else {
                stack.addLast("frames", limits, new Http2FrameDuplex(server));
            }
            stack.addLast("objects", limits, new Http2ObjectDuplex(server));
            stack.addLastDecoder("aggregate", limits, server ? new HttpRequestAggregator() : new HttpResponseAggregator());
            stack.addLastDecoder("app", limits, new ProtoHandler<HttpObject, Object>() {
                @Override
                public void onActive(ProtoContext context) {
                    application.complete(context);
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                    while (src.hasMore()) {
                        HttpObject message = src.takeMessage();
                        try {
                            assertTrue(context.context(SslContext.class).isReady());
                            if (server) {
                                FullHttpRequest request = (FullHttpRequest) message;
                                assertFalse(request.isBad());
                                received.add(request.uri());
                                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK);
                                response.streamId(request.streamId());
                                response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "0");
                                context.sendData(response);
                            } else {
                                FullHttpResponse response = (FullHttpResponse) message;
                                assertFalse(response.isBad());
                                assertEquals(0, response.content().readableBytes());
                                received.add(response.streamId() + ":" + response.status().code());
                            }
                        } finally {
                            message.release();
                        }
                    }
                    return ProtoStatus.Next;
                }
            });
        }

        private void send(int stream, String path) throws Exception {
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, path).streamId(stream);
            request.scheme("https");
            request.addHeader(HttpHeaderNames.HOST, "localhost");
            application.get(5, TimeUnit.SECONDS).sendData(request);
        }

        @Override
        public void close() throws IOException {
            try {
                manager.shutdown();
            } finally {
                try {
                    if (socket != null) {
                        socket.close();
                    }
                } finally {
                    if (listener != null) {
                        listener.close();
                    }
                }
            }
        }
    }

    private static MetaData readHeaders(InputStream input, OutputStream output, HpackDecoder decoder, int stream) throws Exception {
        for (int i = 0; i < 20; i++) {
            byte[] header = read(input, 9);
            int length = (header[0] & 255) << 16 | (header[1] & 255) << 8 | header[2] & 255;
            assertTrue(length <= 16384);
            byte[] payload = read(input, length);
            int id = ByteBuffer.wrap(header, 5, 4).getInt() & 0x7fffffff;
            if (header[3] == 4) {
                assertEquals(0, id);
                if ((header[4] & 1) == 0) {
                    writeFrame(output, 4, 1, 0, new byte[0]);
                }
            } else if (header[3] == 1) {
                assertEquals(stream, id);
                assertEquals(5, header[4]);
                return decoder.decode(ByteBuffer.wrap(payload));
            } else {
                fail("Unexpected HTTP/2 frame type " + header[3]);
            }
        }
        throw new IOException("Missing HTTP/2 headers");
    }

    private static byte[] read(InputStream input, int length) throws IOException {
        byte[] data = input.readNBytes(length);
        if (data.length != length) {
            throw new EOFException();
        }

        return data;
    }

    private static void writeFrame(OutputStream output, int type, int flags, int stream, byte[] payload) throws IOException {
        DataOutputStream wire = new DataOutputStream(output);
        wire.writeByte(payload.length >>> 16);
        wire.writeByte(payload.length >>> 8);
        wire.writeByte(payload.length);
        wire.writeByte(type);
        wire.writeByte(flags);
        wire.writeInt(stream);
        wire.write(payload);
        wire.flush();
    }
}
