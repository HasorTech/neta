/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h3.interop;
import java.io.ByteArrayInputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.channel.transport.quic.real.KwikHttp3Peer;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.h3.Http3Context;
import net.hasor.neta.codec.http.h3.Http3Settings;
import net.hasor.neta.codec.http.h3.Http3TicketPolicy;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslUtils;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tech.kwik.core.QuicClientConnection;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicStream;
import tech.kwik.core.impl.QuicClientConnectionImpl;
import tech.kwik.qpack.Decoder;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class Http3AlpnInteropTest {
    @ParameterizedTest
    @EnumSource(value = QuicConnection.QuicVersion.class, names = { "V1", "V2" })
    void routesOrdinaryAndEarlyRequestsOnOnePort(QuicConnection.QuicVersion version) throws Exception {
        var tls = new SslCertConfig();
        Path ca = Path.of("../neta-core/src/test/resources/ssl/ca");
        try (var cert = Files.newInputStream(ca.resolve("server.crt")); var key = Files.newInputStream(ca.resolve("server.pem"))) {
            tls.setCertChainDirect(SslUtils.toX509Certificates(cert));
            tls.setPrivateKeyDirect(SslUtils.toPrivateKey(key, null));
        }
        tls.setAppProtocol(new String[] { "h3", "my-rpc" });
        var quic = new QuicSoConfig().setQuicVersion(version == QuicConnection.QuicVersion.V1 ? QuicVersion.V1 : QuicVersion.V2);
        quic.setSslConfig(tls);
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("server", tls.getCertChainDirect()[0]);

        var callbacks = new CopyOnWriteArrayList<QuicStreamChannel>();
        var replies = new LinkedBlockingQueue<java.util.concurrent.Future<?>>();
        var settings = Http3Settings.defaultLocalSettings(true).qpackMaxTableCapacity(63);
        var httpTickets = new Http3TicketPolicy(settings);
        var rpcTickets = new AtomicReference<>(QuicTicketPolicy.ACCEPT);
        var decisions = new CopyOnWriteArrayList<String>();
        quic.setTicketPolicy(new QuicTicketPolicy() {
            private QuicTicketPolicy forProtocol(QuicTicketContext ctx) {
                return switch (ctx.tls().applicationProtocol()) {
                    case "h3" -> httpTickets;
                    case "my-rpc" -> rpcTickets.get();
                    default -> QuicTicketPolicy.REJECT;
                };
            }

            @Override
            public QuicTicketDecision decideTicket(QuicTicketContext ctx) {
                return forProtocol(ctx).decideTicket(ctx);
            }

            @Override
            public boolean acceptRemoteTicket(QuicTicketContext ctx, Optional<byte[]> savedSnapshot) {
                boolean accepted = forProtocol(ctx).acceptRemoteTicket(ctx, savedSnapshot);
                decisions.add(ctx.tls().applicationProtocol() + "=" + accepted);
                return accepted;
            }
        });
        ProtoInitializer h3 = Http3ConnectionHandler.withDefaults(settings, ctx -> {
            callbacks.add((QuicStreamChannel) ctx.getChannel());
            ctx.addLast("aggregator", new HttpServerDuplexAggregator(4096));
            ctx.addLastDecoder("http", (ProtoHandler<FullHttpRequest, Object>) (handler, src, dst) -> {
                while (src.hasMore()) {
                    var req = src.takeMessage();
                    try {
                        replies.add(handler.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.OK, ByteBuf.wrap(req.content().asByteArray()))));
                    } finally {
                        req.release();
                    }
                }
                return ProtoStatus.Next;
            });
        });
        settings.qpackMaxTableCapacity(1); // The handler and ticket policy have already captured their settings.
        ProtoInitializer rpc = ctx -> {
            ctx.addLast(new net.hasor.neta.codec.QuicMessageByteBufDuplex());
            ctx.addLastDecoder("rpc", (ProtoHandler<ByteBuf, Object>) (handler, src, dst) -> {
                while (src.hasMore()) {
                    ByteBuf msg = src.takeMessage();
                    if (msg.readableBytes() > 0) {
                        handler.sendData(msg);
                    } else {
                        msg.release();
                    }
                }
                return ProtoStatus.Next;
            });
        };
        ProtoRoutingDataSelector<ByteBuf, ByteBuf> byAlpn = (ctx, src, dst) -> ctx.context(SslContext.class).getApplicationProtocol();
        var manager = new NetManager();
        try {
            var listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> ctx.nextRouteAsStatic("alpn", byAlpn, routes -> {
                routes.branchByInitializer("h3", h3);
                routes.branchByInitializer("my-rpc", rpc);
            }), quic);
            int port = listener.getListenPort();
            var client = QuicClientConnection.newBuilder().host("localhost").preferIPv4().port(port).customTrustStore(trust).version(version).applicationProtocol("h3").maxOpenPeerInitiatedUnidirectionalStreams(5).build();
            var controls = new LinkedBlockingQueue<QuicStream>();
            client.setPeerInitiatedStreamCallback(controls::add);
            var rpcPeer = QuicClientConnection.newBuilder().host("localhost").preferIPv4().port(port).customTrustStore(trust).version(version).applicationProtocol("my-rpc").build();
            try {
                client.connect();
                var control = controls.poll(3, TimeUnit.SECONDS);
                assertNotNull(control, "server opened its control stream");
                assertEquals(0, control.getInputStream().read());
                assertEquals(4, control.getInputStream().read());
                var controlInput = control.getInputStream();
                int settingsLength = controlInput.read();
                assertTrue(settingsLength > 0 && settingsLength < 64);
                byte[] advertised = controlInput.readNBytes(settingsLength);
                long advertisedCapacity = -1;
                for (int offset = 0; offset < advertised.length; ) {
                    long[] id = QuicVarInt.decode(advertised, offset);
                    offset += (int) id[1];
                    long[] value = QuicVarInt.decode(advertised, offset);
                    offset += (int) value[1];
                    if (id[0] == Http3Settings.SETTINGS_QPACK_MAX_TABLE_CAPACITY) {
                        advertisedCapacity = value[0];
                    }
                }
                assertEquals(63, advertisedCapacity);
                var inboundControl = client.createStream(false);
                // SETTINGS_MAX_FIELD_SECTION_SIZE = 60, then MAX_PUSH_ID = 1.
                inboundControl.getOutputStream().write(new byte[] { 0, 4, 2, 6, 60, 13, 1, 1 });
                inboundControl.getOutputStream().flush();

                var first = client.createStream(true);
                var second = client.createStream(true);
                for (var stream : List.of(first, second)) {
                    String path = "/" + stream.getStreamId();
                    stream.getOutputStream().write(KwikHttp3Peer.request("/", path));
                    stream.getOutputStream().close();
                }
                for (var stream : List.of(first, second)) {
                    var sent = replies.poll(3, TimeUnit.SECONDS);
                    assertNotNull(sent, "full HTTP request delivered");
                    sent.get(3, TimeUnit.SECONDS);
                    var input = stream.getInputStream();
                    assertEquals(1, input.read(), "response HEADERS on request stream");
                    var headers = new ByteArrayInputStream(input.readNBytes(input.read()));
                    assertTrue(Decoder.newBuilder().build().decodeStream(headers).contains(Map.entry(":status", "200")));
                    assertEquals(0, input.read());
                    assertEquals("payload:/" + stream.getStreamId(), new String(input.readNBytes(input.read()), StandardCharsets.US_ASCII));
                    assertEquals(-1, input.read());
                }
                rpcPeer.connect();
                var rpcStream = rpcPeer.createStream(true);
                byte[] ping = "rpc ping".getBytes(StandardCharsets.US_ASCII);
                rpcStream.getOutputStream().write(ping);
                rpcStream.getOutputStream().flush();
                assertArrayEquals(ping, rpcStream.getInputStream().readNBytes(ping.length));

                assertEquals(2, callbacks.size());
                assertSame(callbacks.get(0).getParent(), callbacks.get(1).getParent());
                assertEquals(List.of((long) first.getStreamId(), (long) second.getStreamId()), callbacks.stream().map(QuicStreamChannel::getStreamId).sorted().toList());
                var h3Context = callbacks.get(0).getParent().findProtoContext(Http3Context.class);
                assertNotNull(h3Context);
                assertEquals(60, h3Context.maxFieldSectionSize());
                for (var stream : callbacks) {
                    assertSame(h3Context, stream.findProtoContext(Http3Context.class));
                }
                // The server also opens its QPACK encoder and decoder streams after the control stream.
                var qpackEncoderStream = controls.poll(3, TimeUnit.SECONDS);
                assertNotNull(qpackEncoderStream, "server opened its QPACK encoder stream");
                assertEquals(2, qpackEncoderStream.getInputStream().read(), "QPACK encoder stream type");
                var qpackDecoderStream = controls.poll(3, TimeUnit.SECONDS);
                assertNotNull(qpackDecoderStream, "server opened its QPACK decoder stream");
                assertEquals(3, qpackDecoderStream.getInputStream().read(), "QPACK decoder stream type");
                assertTrue(controls.isEmpty());

                assertPushStreams(h3Context, controls);

                h3Context.sendGoaway(8);
                assertArrayEquals(new byte[] { 7, 1, 8 }, controlInput.readNBytes(3));

                var h3Ticket = KwikHttp3Peer.awaitEarlyTicket(client);
                var rpcTicket = KwikHttp3Peer.awaitEarlyTicket(rpcPeer);
                rpcTickets.set(QuicTicketPolicy.REJECT);
                checkResumption(port, version, trust, "h3", h3Ticket);
                checkResumption(port, version, trust, "my-rpc", rpcTicket);
                assertEquals(List.of("h3=true"), decisions);
                assertEquals(5, callbacks.size());
            } finally {
                rpcPeer.close();
                client.close();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void assertPushStreams(Http3Context h3, LinkedBlockingQueue<QuicStream> peerStreams) throws Exception {
        // The raw peer verifies the push stream wire format independently of PUSH_PROMISE handling.
        var first = h3.openPushStream(h3.allocatePushId()).get(3, TimeUnit.SECONDS);
        var second = h3.openPushStream(h3.allocatePushId()).get(3, TimeUnit.SECONDS);
        assertSame(h3, first.findProtoContext(Http3Context.class));
        assertSame(h3, second.findProtoContext(Http3Context.class));
        // Write in reverse order to verify that each encoder retained the ID assigned at open.
        for (var stream : List.of(second, first)) {
            stream.sendData(new DefaultFullHttpResponse(HttpVersion.HTTP_3_0, HttpStatus.OK, ByteBuf.EMPTY)).get(3, TimeUnit.SECONDS);
        }
        var expectedIds = Map.of(first.getStreamId(), 0, second.getStreamId(), 1);
        for (int i = 0; i < expectedIds.size(); i++) {
            var stream = peerStreams.poll(3, TimeUnit.SECONDS);
            assertNotNull(stream);
            var input = stream.getInputStream();
            assertEquals(1, input.read(), "push stream type");
            assertEquals(expectedIds.get((long) stream.getStreamId()).intValue(), input.read(), "Push ID");
            assertEquals(1, input.read(), "response HEADERS after the push preface");
            var headers = new ByteArrayInputStream(input.readNBytes(input.read()));
            assertTrue(Decoder.newBuilder().build().decodeStream(headers).contains(Map.entry(":status", "200")));
            assertEquals(-1, input.read());
        }
    }

    private static void checkResumption(int port, QuicConnection.QuicVersion version, KeyStore trust, String alpn, KwikHttp3Peer.EarlyTicket ticket) throws Exception {
        boolean http = alpn.equals("h3");
        byte[] request = http ? KwikHttp3Peer.request("/", "/early") : "early-rpc".getBytes(StandardCharsets.US_ASCII);
        var wire = new KwikHttp3Peer.EarlyStreamLog(request);
        var peer = (QuicClientConnectionImpl) QuicClientConnection.newBuilder().host("localhost").preferIPv4().port(port).customTrustStore(trust).version(version).applicationProtocol(alpn).sessionTicket(ticket.sessionTicket).logger(wire).build();
        try {
            var streams = ticket.connect(peer, request);
            wire.verify();
            assertEquals(version, peer.getQuicVersion());
            assertTrue(peer.getServerCertificateChain().isEmpty(), "TLS resumed using the ticket");
            if (http) {
                assertEquals(QuicClientConnectionImpl.EarlyDataStatus.Accepted, peer.getEarlyDataStatus());
                var control = peer.createStream(false);
                control.getOutputStream().write(new byte[] { 0, 4, 0 });
                control.getOutputStream().flush();
                var input = streams.get(0).getInputStream();
                assertEquals(1, input.read());
                var headers = new ByteArrayInputStream(input.readNBytes(input.read()));
                assertTrue(Decoder.newBuilder().build().decodeStream(headers).contains(Map.entry(":status", "200")));
                assertEquals(0, input.read());
                assertEquals("payload:/early", new String(input.readNBytes(input.read()), StandardCharsets.US_ASCII));
                assertEquals(-1, input.read());
            } else {
                // Kwik 0.12.4 leaves the status at Requested when EncryptedExtensions omits early_data.
                assertNotEquals(QuicClientConnectionImpl.EarlyDataStatus.Accepted, peer.getEarlyDataStatus());
                assertArrayEquals(request, streams.get(0).getInputStream().readNBytes(request.length));
                wire.verifyRetransmission();
                var ordinary = peer.createStream(true);
                byte[] ping = "after-rejection".getBytes(StandardCharsets.US_ASCII);
                ordinary.getOutputStream().write(ping);
                ordinary.getOutputStream().flush();
                assertArrayEquals(ping, ordinary.getInputStream().readNBytes(ping.length));
            }
        } finally {
            peer.close();
        }
    }

}
