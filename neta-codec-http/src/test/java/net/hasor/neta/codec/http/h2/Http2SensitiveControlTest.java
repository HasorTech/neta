/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "aggregate={0},oneSlot={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http2SensitiveControlTest extends AbstractHttp2Test {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean aggregate : new boolean[] { false, true }) {
            for (boolean oneSlot : new boolean[] { false, true })
                result.add(new Object[] { aggregate, oneSlot });
        }

        return result;
    }

    private final boolean aggregate;
    private final boolean oneSlot;

    public Http2SensitiveControlTest(boolean aggregate, boolean oneSlot) {
        this.aggregate = aggregate;
        this.oneSlot = oneSlot;
    }

    @Test
    public void requestControlFieldsSurviveForwarding() throws Throwable {
        forward(true, false, 0, true);
    }

    @Test
    public void connectAuthoritySurvivesTargetConversion() throws Throwable {
        forward(true, true, 0, true);
    }

    @Test
    public void finalResponseStatusSurvivesForwarding() throws Throwable {
        forward(false, false, 200, true);
    }

    @Test
    public void informationalStatusSurvivesWithoutTaintingFinalResponse() throws Throwable {
        forward(false, false, 103, true);
    }

    @Test
    public void ordinaryControlFieldsRemainOrdinary() throws Throwable {
        forward(true, false, 0, false);
        forward(false, false, 200, false);
    }

    @Test
    public void targetSensitivityDoesNotDependOnMethod() throws Throwable {
        forward(true, false, 0, false, true);
        forward(true, true, 0, false, true);
    }

    @Test
    public void methodSensitivityDoesNotTaintTarget() throws Throwable {
        forward(true, false, 0, true, false);
        forward(true, true, 0, true, false);
    }

    private void forward(boolean request, boolean connect, int status, boolean sensitive) throws Throwable {
        forward(request, connect, status, sensitive, sensitive);
    }

    private void forward(boolean request, boolean connect, int status, boolean sensitive, boolean targetSensitive) throws Throwable {
        autoCloseNeta(manager -> {
            ProtoConfig limits = new ProtoConfig();
            if (this.oneSlot) {
                limits.setRcvSlotSize(1);
                limits.setSndSlotSize(1);
            }
            VirtualPipe incoming = openVirtualPipe(manager, ctx -> {
                ctx.addLast("h2", limits, new Http2ObjectDuplex(request));
                if (this.aggregate) {
                    ctx.addLastDecoder("aggregate", limits, request ? new HttpRequestAggregator() : new HttpResponseAggregator());
                }
            }, request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
            VirtualPipe outgoing = openVirtualPipe(manager, ctx -> ctx.addLast("h2", limits, new Http2ObjectDuplex(!request)), request ? VrtSoConfig.asClient() : VrtSoConfig.asServer());
            List<HttpObject> decoded = new ArrayList<>();
            List<Http2Frame> encoded = new ArrayList<>();
            HttpHeaders source = new DefaultHttpHeaders();

            try {
                if (request) {
                    source.addHeader(":method", connect ? "CONNECT" : "GET", sensitive);
                    if (!connect) {
                        source.addHeader(":path", "/", targetSensitive);
                        source.addHeader(":scheme", "https");
                    }
                    source.addHeader(":authority", "example.test:443", connect && targetSensitive);
                } else {
                    prepareHttp2ResponseDecoder(incoming, 1, HttpMethod.GET, "/");
                    prepareHttp2ResponseEncoder(outgoing, 1);
                    source.addHeader(":status", Integer.toString(status), sensitive);
                }
                decoded.addAll(receiveAndIntBound(incoming, Http2Frame.headers(1, status == 103 ? 4 : 5, encodeHeaders(source))));

                assertFalse(decoded.isEmpty());
                assertTrue(decoded.stream().noneMatch(HttpObject::isBad), decoded.toString());
                HttpObject[] transfer = decoded.toArray(new HttpObject[0]);
                decoded.clear();
                encoded.addAll(sendAndOutBound(outgoing, (Object[]) transfer));
                assertFields(encoded, request, connect, status, sensitive, targetSensitive);
                free(encoded);
                encoded.clear();
                if (status == 103) {
                    source.clearHeader();
                    source.addHeader(":status", "200");
                    decoded.addAll(receiveAndIntBound(incoming, Http2Frame.headers(1, 5, encodeHeaders(source))));
                    transfer = decoded.toArray(new HttpObject[0]);
                    decoded.clear();
                    encoded.addAll(sendAndOutBound(outgoing, (Object[]) transfer));
                    assertFields(encoded, false, false, 200, false, false);
                }

                assertTrue(incoming.channelInboundErrors().isEmpty(), incoming.channelInboundErrors().toString());
                assertTrue(outgoing.channelOutboundErrors().isEmpty(), outgoing.channelOutboundErrors().toString());
            } finally {
                source.release();
                free(decoded);
                free(encoded);
                incoming.channel().closeNow();
                outgoing.channel().closeNow();
            }
        });
    }

    private static void assertFields(List<Http2Frame> frames, boolean request, boolean connect, int status, boolean sensitive, boolean targetSensitive) {
        Http2Frame frame = findFrame(frames, Http2FrameType.HEADERS);
        assertNotNull(frame, frames.toString());
        HttpHeaders fields = decodeHeaderBlock(frame);
        try {
            if (request) {
                assertEquals(connect ? "CONNECT" : "GET", fields.getString(":method"));
                assertSensitivity(fields, ":method", sensitive);
                assertSensitivity(fields, connect ? ":authority" : ":path", targetSensitive);
            } else {
                assertEquals(Integer.toString(status), fields.getString(":status"));
                assertSensitivity(fields, ":status", sensitive);
            }
        } finally {
            fields.release();
        }
    }

    private static void assertSensitivity(HttpHeaders headers, String field, boolean expected) {
        List<Boolean> actual = new ArrayList<>();
        headers.forEachHeader((name, value, sensitive) -> {
            if (StringUtils.equals(name, field)) {
                actual.add(sensitive);
            }
        });
        assertEquals(List.of(expected), actual, field);
    }
}
