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
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLHandshakeException;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.AbstractHttpTest;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.h2.Http2FrameDecoder;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2FrameEncoder;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.bouncycastle.tls.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "split={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2TlsCompressionInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false, false }, new Object[] { false, true }, new Object[] { true, false }, new Object[] { true, true });
    }

    private final boolean split;
    private final boolean oneSlot;

    public Http2TlsCompressionInteropTest(boolean split, boolean oneSlot) {
        this.split = split;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientOffersOnlyNullAndRejectsNonNullServerCompression() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            byte[] hello = handshake(endpoint.socket, HandshakeType.client_hello);
            ClientHello parsed = ClientHello.parse(new ByteArrayInputStream(hello), null);
            ByteArrayInputStream fields = helloFields(hello);
            TlsUtils.readOpaque16(fields);

            assertArrayEquals(new short[] { CompressionMethod._null }, TlsUtils.readUint8ArrayWithUint8Length(fields, 1));
            assertEquals(ProtocolVersion.TLSv12, parsed.getVersion());
            Hashtable<Integer, byte[]> extensions = new Hashtable<>();
            TlsExtensionsUtils.addALPNExtensionServer(extensions, ProtocolName.HTTP_2_TLS);
            ByteArrayOutputStream encoded = new ByteArrayOutputStream();
            new ServerHello(ProtocolVersion.TLSv12, random(), new byte[0], CipherSuite.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, extensions).encode(null, encoded);
            byte[] malicious = encoded.toByteArray();
            ByteArrayInputStream serverFields = helloFields(malicious);
            TlsUtils.readUint16(serverFields);
            int compressionOffset = malicious.length - serverFields.available();
            assertEquals(0, malicious[compressionOffset]);
            malicious[compressionOffset] = 1;
            sendHandshake(endpoint.socket, HandshakeType.server_hello, malicious);
            byte[] alert = record(endpoint.socket, ContentType.alert);
            assertArrayEquals(new byte[] { (byte) AlertLevel.fatal, (byte) AlertDescription.illegal_parameter }, alert);
            assertEquals(-1, endpoint.socket.getInputStream().read());
            Throwable error = endpoint.failed.get(3, TimeUnit.SECONDS);
            Throwable observed = error;

            while (error != null && !(error instanceof SSLHandshakeException))
                error = error.getCause();
            assertNotNull(error, "Non-null compression must fail at TLS admission: " + observed);
            endpoint.closed.get(3, TimeUnit.SECONDS);

            assertEquals(1, endpoint.errors.size());
            assertEquals(1, endpoint.closes.get());
            assertEquals(0, endpoint.messages.get());
            assertFalse(endpoint.application.get(3, TimeUnit.SECONDS).context(SslContext.class).isReady());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void serverChoosesNullRegardlessOfPeerCompressionPreference() throws Exception {
        for (short[] offered : new short[][] { { 0, 1 }, { 1, 0 } }) {
            try (Endpoint endpoint = new Endpoint(true)) {
                Hashtable<Integer, byte[]> extensions = new Hashtable<>();
                Vector<ProtocolName> alpn = new Vector<>();
                alpn.add(ProtocolName.HTTP_2_TLS);
                TlsExtensionsUtils.addALPNExtensionClient(extensions, alpn);
                Vector<Integer> groups = new Vector<>();
                groups.add(NamedGroup.secp256r1);
                TlsExtensionsUtils.addSupportedGroupsExtension(extensions, groups);
                Vector<SignatureAndHashAlgorithm> signatures = new Vector<>();
                signatures.add(new SignatureAndHashAlgorithm(HashAlgorithm.sha256, SignatureAlgorithm.rsa));
                TlsExtensionsUtils.addSignatureAlgorithmsExtension(extensions, signatures);
                Vector<ServerName> names = new Vector<>();
                names.add(new ServerName(NameType.host_name, "localhost".getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
                TlsExtensionsUtils.addServerNameExtensionClient(extensions, names);
                ByteArrayOutputStream encoded = new ByteArrayOutputStream();
                new ClientHello(ProtocolVersion.TLSv12, random(), new byte[0], null, new int[] { CipherSuite.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, CipherSuite.TLS_EMPTY_RENEGOTIATION_INFO_SCSV }, extensions, 0).encode(null, encoded);
                byte[] ordinary = encoded.toByteArray();
                ByteArrayInputStream fields = helloFields(ordinary);
                TlsUtils.readOpaque16(fields);
                int prefix = ordinary.length - fields.available();
                TlsUtils.readUint8ArrayWithUint8Length(fields, 1);
                ByteArrayOutputStream modified = new ByteArrayOutputStream();
                modified.write(ordinary, 0, prefix);
                TlsUtils.writeUint8ArrayWithUint8Length(offered, modified);
                fields.transferTo(modified);
                sendHandshake(endpoint.socket, HandshakeType.client_hello, modified.toByteArray());
                byte[] response = handshake(endpoint.socket, HandshakeType.server_hello);
                // The independent parser rejects every non-null server compression value.
                ServerHello selected = ServerHello.parse(new ByteArrayInputStream(response));
                assertEquals(ProtocolVersion.TLSv12, selected.getVersion());
                assertEquals(CipherSuite.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, selected.getCipherSuite());
                assertEquals(ProtocolName.HTTP_2_TLS, TlsExtensionsUtils.getALPNExtensionServer(selected.getExtensions()));
                assertEquals(0, endpoint.messages.get());
                assertFalse(endpoint.application.get(3, TimeUnit.SECONDS).context(SslContext.class).isReady());
                assertTrue(endpoint.errors.isEmpty(), endpoint.errors.toString());
            }
        }
    }

    private final class Endpoint implements AutoCloseable {
        private final NetManager                      manager     = new NetManager();
        private final CompletableFuture<ProtoContext> application = new CompletableFuture<>();
        private final CompletableFuture<Throwable>    failed      = new CompletableFuture<>();
        private final CompletableFuture<Void>         closed      = new CompletableFuture<>();
        private final Queue<Throwable>                errors      = new ConcurrentLinkedQueue<>();
        private final AtomicInteger                   messages    = new AtomicInteger();
        private final AtomicInteger                   closes      = new AtomicInteger();
        private final Socket                          socket;
        private       ServerSocket                    listener;

        private Endpoint(boolean server) throws Exception {
            try {
                SslConfig ssl = new InteropTls().netaConfig(server, "h2");
                ssl.setProtocols(new String[] { "TLSv1.2" });
                ssl.setCiphers(new String[] { "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" });
                if (!server) {
                    ssl.setPeerHost("localhost");
                    ssl.setEndpointAlgorithm("HTTPS");
                }
                ProtoInitializer initializer = stack -> {
                    ProtoConfig limits = new ProtoConfig();
                    if (oneSlot) {
                        limits.setRcvSlotSize(1);
                        limits.setSndSlotSize(1);
                    }
                    stack.getChannel().subscribe(event -> event.getError() != null, SubscribeMode.SYNC, event -> {
                        errors.add(event.getError());
                        failed.complete(event.getError());
                    });
                    stack.addLast("ssl", limits, new SslDuplex(ssl));
                    if (split) {
                        stack.addLastDecoder("in", limits, new Http2FrameDecoder(server));
                        stack.addLastEncoder("out", limits, new Http2FrameEncoder());
                    } else {
                        stack.addLast("frames", limits, new Http2FrameDuplex(server));
                    }
                    stack.addLast("objects", limits, new Http2ObjectDuplex(server));
                    stack.addLastDecoder("app", limits, new ProtoHandler<HttpObject, Object>() {
                        @Override
                        public void onActive(ProtoContext context) {
                            application.complete(context);
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                src.takeMessage().release();
                                messages.incrementAndGet();
                            }
                            return ProtoStatus.Next;
                        }

                        @Override
                        public void onClose(ProtoContext context) {
                            closes.incrementAndGet();
                            closed.complete(null);
                        }
                    });
                };
                if (server) {
                    NetListen bound = manager.bind(new InetSocketAddress("127.0.0.1", 0), initializer, TcpProvider.newConfig());
                    socket = new Socket("127.0.0.1", bound.getListenPort());
                } else {
                    listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                    listener.setSoTimeout(3000);
                    manager.connectSync(new InetSocketAddress("localhost", listener.getLocalPort()), initializer, TcpProvider.newConfig());
                    socket = listener.accept();
                }
                socket.setSoTimeout(3000);
            } catch (Exception | Error error) {
                try {
                    close();
                } catch (Exception cleanup) {
                    error.addSuppressed(cleanup);
                }
                throw error;
            }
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

    private static ByteArrayInputStream helloFields(byte[] hello) throws IOException {
        ByteArrayInputStream input = new ByteArrayInputStream(hello);
        assertEquals(ProtocolVersion.TLSv12, TlsUtils.readVersion(input));
        TlsUtils.readFully(32, input);
        TlsUtils.readOpaque8(input);
        return input;
    }

    private static byte[] random() {
        byte[] value = new byte[32];
        new SecureRandom().nextBytes(value);
        return value;
    }

    private static byte[] record(Socket socket, int type) throws IOException {
        DataInputStream input = new DataInputStream(socket.getInputStream());
        assertEquals(type, input.readUnsignedByte());
        assertEquals(3, input.readUnsignedByte());
        int minor = input.readUnsignedByte();
        assertTrue(minor >= 1 && minor <= 3);
        int length = input.readUnsignedShort();
        assertTrue(length <= 18432);
        byte[] payload = new byte[length];
        input.readFully(payload);
        return payload;
    }

    private static byte[] handshake(Socket socket, int type) throws IOException {
        ByteArrayInputStream record = new ByteArrayInputStream(record(socket, ContentType.handshake));
        assertEquals(type, TlsUtils.readUint8(record));
        return TlsUtils.readFully(TlsUtils.readUint24(record), record);
    }

    private static void sendHandshake(Socket socket, int type, byte[] body) throws IOException {
        OutputStream output = socket.getOutputStream();
        TlsUtils.writeUint8(ContentType.handshake, output);
        TlsUtils.writeVersion(ProtocolVersion.TLSv12, output);
        TlsUtils.writeUint16(body.length + 4, output);
        TlsUtils.writeUint8(type, output);
        TlsUtils.writeUint24(body.length, output);
        output.write(body);
        output.flush();
    }
}
