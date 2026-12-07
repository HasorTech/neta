/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;

abstract class SslRoutingTestSupport extends AbstractSslTest {
    static SslConfig sslConfig() {
        SslConfig sslConfig = new SslConfig();
        sslConfig.setAuthType(SslAuthKeyType.PEM);
        sslConfig.setPemCertChain("ssl/ca/server.crt");
        sslConfig.setPemPrivate("ssl/ca/server.pem");
        sslConfig.setProtocols(new String[] { SslProtocol.TLS_v1_2 });
        return sslConfig;
    }

    //  Helper: Port unification pipeline (TLS vs plaintext detection)
    static ProtoInitializer createPortUnificationStack(SslConfig sslConf) {
        return ProtoHelper.standard()//
                .nextRouteAsStatic("router", (ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, rcvUp, rcvDown) -> {
                    // rcvUp is null during onActive (connection init) — no data yet, defer routing
                    if (rcvUp.queueSize() == 0) {
                        return null;
                    }

                    ByteBuf data = rcvUp.peekMessage();
                    if (data != null && data.readableBytes() > 0) {
                        byte firstByte = data.getByte(data.readerIndex());
                        return (firstByte == 0x16) ? "tls" : "plain";
                    }

                    return null; // not enough data
                }, r -> {
                    // TLS branch: SSL decryption → string codec
                    r.branch("tls", (ProtoBuilder<ByteBuf, ByteBuf> branch) -> {
                        branch.nextDuplex("SSL", new SslDuplex(sslConf)).nextDuplex("string", AbstractSslTest::doDecoder1, AbstractSslTest::doEncoder1);
                    });
                    // Plaintext branch: direct string codec
                    r.branch("plain", (ProtoBuilder<ByteBuf, ByteBuf> branch) -> {
                        branch.nextDuplex("string", AbstractSslTest::doDecoder1, AbstractSslTest::doEncoder1);
                    });
                }).build();
    }

    //  Helper: Plain text pipeline (no SSL)
    static ProtoInitializer createPlainTextStack() {
        return ProtoHelper.standard().nextDuplex("String", AbstractSslTest::doDecoder1, AbstractSslTest::doEncoder1).build();
    }

    //  Helper: ALPN-based routing after SSL
    //
    //  [SSL] → [ALPN Router] ─── "http/2"      ─── [H2TagHandler] → [StringCodec]
    //                        └── "http/1.1" ── [Http11TagHandler] → [StringCodec]
    static ProtoInitializer createAlpnRoutingStack(SslConfig sslConf, List<String> h2Events, List<String> http11Events) {
        return ctx -> {
            // SSL layer
            ctx.addLast("SSL", new SslDuplex(sslConf));

            // ALPN-based router: after SSL decryption, route by negotiated protocol
            ProtoRoutingDuplex<ByteBuf, ByteBuf> alpnRouter = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, rcvUp, rcvDown) -> {
                SslContext sslContext = context.context(SslContext.class);
                if (sslContext != null && sslContext.isReady()) {
                    String proto = sslContext.getApplicationProtocol();
                    if (StringUtils.equals("http/2", proto)) {
                        return "http/2";
                    }

                    return "http/1.1"; // ALPN negotiated non-h2 protocol
                }

                return null; // SSL not ready yet, defer routing
            });

            alpnRouter.addBranch("http/2", branch -> {
                branch.addLast("tag", createTagHandler("http/2", h2Events));
                branch.addLast("string", (ProtoHandler<ByteBuf, String>) AbstractSslTest::doDecoder1, (ProtoHandler<String, ByteBuf>) AbstractSslTest::doEncoder1);
            });

            alpnRouter.addBranch("http/1.1", branch -> {
                branch.addLast("tag", createTagHandler("http/1.1", http11Events));
                branch.addLast("string", (ProtoHandler<ByteBuf, String>) AbstractSslTest::doDecoder1, (ProtoHandler<String, ByteBuf>) AbstractSslTest::doEncoder1);
            });

            ctx.addLast("alpnRouter", alpnRouter);
        };
    }

    //  Helper: Full combined stack (port unification + SSL + ALPN)
    //
    //  [FirstByte Router] ─── "tls"  ─── [SSL] → [ALPN Router] ─── "http/2"      ── [Tag] → [String]
    //                     │                                     └── "http/1.1" ── [Tag] → [String]
    //                     └── "plain" ── [StringCodec]
    static ProtoInitializer createFullStack(SslConfig sslConf, List<String> h2Events, List<String> http11Events) {
        return ctx -> {
            ProtoRoutingDuplex<ByteBuf, ByteBuf> outerRouter = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, rcvUp, rcvDown) -> {
                // rcvUp is null during onActive (connection init) — no data yet, defer routing
                if (rcvUp.queueSize() == 0) {
                    return null;
                }

                ByteBuf data = rcvUp.peekMessage();
                if (data != null && data.readableBytes() > 0) {
                    byte firstByte = data.getByte(data.readerIndex());
                    return (firstByte == 0x16) ? "tls" : "plain";
                }

                return null;
            });

            // TLS branch with nested ALPN routing
            outerRouter.addBranch("tls", branch -> {
                branch.addLast("SSL", new SslDuplex(sslConf));

                // Nested ALPN router within the TLS branch
                ProtoRoutingDuplex<ByteBuf, ByteBuf> alpnRouter = new ProtoRoutingDuplex<>((ProtoRoutingDataSelector<ByteBuf, ByteBuf>) (context, rcvUp, rcvDown) -> {
                    SslContext sslContext = context.context(SslContext.class);
                    if (sslContext != null && sslContext.isReady()) {
                        String proto = sslContext.getApplicationProtocol();
                        if (StringUtils.equals("http/2", proto)) {
                            return "http/2";
                        }

                        return "http/1.1"; // ALPN negotiated non-h2 protocol
                    }

                    return null; // SSL not ready yet, defer routing
                });

                alpnRouter.addBranch("http/2", b -> {
                    b.addLast("tag", createTagHandler("http/2", h2Events));
                    b.addLast("string", (ProtoHandler<ByteBuf, String>) AbstractSslTest::doDecoder1, (ProtoHandler<String, ByteBuf>) AbstractSslTest::doEncoder1);
                });

                alpnRouter.addBranch("http/1.1", b -> {
                    b.addLast("tag", createTagHandler("http/1.1", http11Events));
                    b.addLast("string", (ProtoHandler<ByteBuf, String>) AbstractSslTest::doDecoder1, (ProtoHandler<String, ByteBuf>) AbstractSslTest::doEncoder1);
                });

                branch.addLast("alpnRouter", alpnRouter);
            });

            // Plaintext branch
            outerRouter.addBranch("plain", branch -> {
                branch.addLast("string", (ProtoHandler<ByteBuf, String>) AbstractSslTest::doDecoder1, (ProtoHandler<String, ByteBuf>) AbstractSslTest::doEncoder1);
            });

            ctx.addLast("router", outerRouter);
        };
    }

    //  Helper: Tag handler — prefixes messages with protocol tag
    //  and records events for test assertions
    //
    //  RCV: ByteBuf → ByteBuf (prepend "[proto]" to content)
    //  SND: pass through

    @SuppressWarnings("unchecked")
    static ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf> createTagHandler(String proto, List<String> events) {
        return new ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf>() {
            @Override
            public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
                events.add("init");
            }

            @Override
            public void onActive(ProtoContext context) {
                events.add("active");
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
                if (isRcv) {
                    events.add("message");
                    ByteBuf data;
                    while ((data = rcvUp.takeMessage()) != null) {
                        try {
                            // Prepend protocol tag
                            byte[] tag = ("[" + proto + "]").getBytes();
                            byte[] original = new byte[(int) data.readableBytes()];
                            data.readBytes(original);
                            byte[] tagged = new byte[tag.length + original.length];
                            System.arraycopy(tag, 0, tagged, 0, tag.length);
                            System.arraycopy(original, 0, tagged, tag.length, original.length);
                            rcvDown.offerMessage(ByteBuf.wrap(tagged));
                        } finally {
                            data.release();
                        }
                    }
                } else {
                    // SND passthrough
                    ByteBuf data;
                    while ((data = sndUp.takeMessage()) != null) {
                        sndDown.offerMessage(data);
                    }
                }
                return ProtoStatus.Next;
            }

            @Override
            public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) {
                events.add("error");
                return ProtoStatus.Next;
            }

            @Override
            public void onClose(ProtoContext context) {
                events.add("close");
            }
        };
    }

    // Test 1: Port unification — SSL vs plaintext auto-detection
    //
    // Server pipeline:
    //   [Router] ─── "tls"  ─── [SslDuplex] → [StringCodec]
    //            └── "plain" ── [StringCodec]
    //
    // Client sends plaintext → routed to "plain" branch

    // Test 2: Port unification — SSL connection detected and routed
    //
    // Server pipeline:
    //   [Router] ─── "tls"  ─── [SslDuplex] → [StringCodec]
    //            └── "plain" ── [StringCodec]
    //
    // Client uses SSL → routed to "tls" branch → SSL handshake → data exchange

    // Test 3: ALPN negotiation — server selects "h2" protocol via ALPN
    //
    // Both client and server configure ALPN with ["h2", "http/1.1"]
    // Server selector returns "h2"
    // After handshake, verify negotiated protocol is "h2"

    // Test 4: ALPN negotiation — server selects "http/1.1" (fallback)
    //
    // Client offers ["h2", "http/1.1"], server forces "http/1.1"

    // Test 5: ALPN with routing pipeline — SSL + ALPN-based sub-pipeline
    //
    // Server pipeline:
    //   [SslDuplex] → [ALPN Router] ─── "h2"      ─── [H2Handler]
    //                                 └── "http/1.1" ── [Http11Handler]
    //
    // After SSL handshake with ALPN, route to appropriate protocol handler

    // Test 6: ALPN → http/1.1 branch with data exchange
    //
    // Same as test 5 but ALPN selects "http/1.1"

    // Test 7: ALPN with single protocol — client only offers "http/2"

    // Test 8: Port unification + ALPN combined
    //
    // Full stack: first-byte routing → TLS branch → ALPN routing
    //
    // [FirstByte Router] ─── "tls"  ─── [SSL] → [ALPN Router] ─── "http/2"      ─ [http/2 Handler]
    //                    │                                     └── "http/1.1"   ─ [HTTP/1.1 Handler]
    //                    └── "plain" ── [StringCodec]
    //
    // Test: SSL client with ALPN → http/2 branch

    // Test 9: ALPN negotiation via SslEvent network event
    //
    // Verify that SslEvent (handshake completion) is propagated through
    // the routing pipeline to sub-pipeline branches
}
