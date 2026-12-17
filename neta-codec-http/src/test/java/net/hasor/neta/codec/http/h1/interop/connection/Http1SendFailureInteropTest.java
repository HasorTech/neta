/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0},nested={1},oneSlot={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1SendFailureInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (String transport : new String[] { "TCP", "TLSv1.2", "TLSv1.3" }) {
            for (boolean nested : new boolean[] { false, true }) {
                for (boolean oneSlot : new boolean[] { false, true })
                    result.add(new Object[] { transport, nested, oneSlot });
            }
        }

        return result;
    }

    private final String  transport;
    private final boolean nested;
    private final boolean oneSlot;

    public Http1SendFailureInteropTest(String transport, boolean nested, boolean oneSlot) {
        this.transport = transport;
        this.nested = nested;
        this.oneSlot = oneSlot;
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedHttpResponseFailsTheSendFutureAndTheIndependentClient() throws Exception {
        InteropTls tls = StringUtils.equals(transport, "TCP") ? null : new InteropTls();
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (tls != null) {
            ssl.setSslContext(tls.clientContext);
            ssl.setIncludeProtocols(transport);
            ssl.setEndpointIdentificationAlgorithm("HTTPS");
        }
        HttpClient client = tls == null ? new HttpClient() : new HttpClient(ssl);
        NetManager manager = new NetManager();
        LinkedBlockingQueue<Future<?>> sent = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<ByteBuf> bodies = new LinkedBlockingQueue<>();

        try {
            NetListen listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                if (tls != null) {
                    SslConfig config = tls.netaConfig(true, "http/1.1");
                    config.setProtocols(new String[] { transport });
                    ctx.addLast("tls", limits, new SslDuplex(config));
                }
                ProtoInitializer http = branch -> {
                    branch.addLast("http", limits, new HttpServerDuplex());
                    branch.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                    branch.addLastDecoder("application", limits, new ProtoHandler<HttpObject, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                FullHttpRequest request = (FullHttpRequest) src.takeMessage();
                                boolean bad;
                                try {
                                    assertFalse(request.isBad());
                                    if (tls != null) {
                                        assertEquals(transport, context.context(SslContext.class).getProtocol());
                                    }
                                    bad = StringUtils.equals(request.uri(), "/bad");
                                } finally {
                                    request.release();
                                }
                                ByteBuf body = ByteBuf.wrap(new byte[] { 'o', 'k' });
                                bodies.add(body);
                                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, body);
                                response.addHeader("content-length", bad ? "not-a-number" : "2");
                                sent.add(context.sendData(response));
                            }
                            return ProtoStatus.Next;
                        }
                    });
                };
                if (nested) {
                    ctx.nextRouteAsStatic("outer", limits, "http", routes -> {
                        routes.branchByInitializer("http", outer -> {
                            outer.nextRouteAsStatic("inner", limits, "http", inner -> inner.branchByInitializer("http", http));
                        });
                    });
                } else {
                    http.config(ctx);
                }
            }, TcpProvider.newConfig());
            client.start();
            String base = (tls == null ? "http" : "https") + "://localhost:" + listener.getListenPort();
            try {
                client.newRequest(base + "/bad").timeout(5, TimeUnit.SECONDS).send();
                fail("Jetty accepted an unencodable HTTP response");
            } catch (ExecutionException expected) {
                assertNotNull(expected.getCause());
            }
            Future<?> rejected = sent.poll(5, TimeUnit.SECONDS);
            assertNotNull(rejected);
            try {
                rejected.get(5, TimeUnit.SECONDS);
                fail("failed encoding was reported as a successful send");
            } catch (ExecutionException expected) {
                assertInstanceOf(HttpProtocolException.class, expected.getCause(), expected.toString());
            }
            assertEquals("ok", client.newRequest(base + "/ok").timeout(5, TimeUnit.SECONDS).send().getContentAsString());
            Future<?> accepted = sent.poll(5, TimeUnit.SECONDS);
            assertNotNull(accepted);
            accepted.get(5, TimeUnit.SECONDS);
        } finally {
            try {
                client.stop();
            } finally {
                manager.shutdown();
            }
            for (ByteBuf body : bodies)
                assertEquals(0, body.refCnt());
        }
    }
}
