/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.framing;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "request={0}, version={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1FieldSyntaxTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { true, "HTTP/1.0" }, { true, "HTTP/1.1" }, { false, "HTTP/1.0" }, { false, "HTTP/1.1" } });
    }

    private final boolean request;
    private final String  version;

    public Http1FieldSyntaxTest(boolean request, String version) {
        this.request = request;
        this.version = version;
    }

    @Test
    public void tokenNamesAndOpaqueValuesSurviveEverySplit() throws Throwable {
        String name = "X!#$%&'*+-.^_`|~09AZaz";
        everySplit(name + ": \tvalue \t\u0080\u00ff \t\r\n", name, "value \t\u0080\u00ff", false);
        everySplit("X-Empty:\t \r\n", "X-Empty", "", false);
    }

    @Test
    public void invalidNameOctetsAreRejected() throws Throwable {
        for (char value : new char[] { ' ', '\t', '\0', '(', ')', '<', '>', '@', ',', ';', '\\', '"', '/', '[', ']', '?', '=', '{', '}', 127, 128, 255 }) {
            everySplit("X" + value + "Bad: value\r\n", null, null, true);
        }
        everySplit(": value\r\n", null, null, true);
    }

    @Test
    public void whitespaceBeforeColonIsRejected() throws Throwable {
        everySplit("X-Bad : value\r\n", null, null, true);
        everySplit("X-Bad\t: value\r\n", null, null, true);
    }

    @Test
    public void controlOctetsInValuesAreRejected() throws Throwable {
        for (char value : new char[] { 0, 1, 8, 11, 12, 13, 14, 31, 127 }) {
            everySplit("X-Bad: left" + value + "right\r\n", null, null, true);
        }
        everySplit("X-Bad: value\r\r\n", null, null, true);
    }

    @Test
    public void obsoleteFoldingFollowsEndpointAndVersionRules() throws Throwable {
        boolean reject = this.request && StringUtils.equals(this.version, "HTTP/1.1");
        everySplit("X-Fold: first\r\n \tsecond: part\r\n\t third\r\n", "X-Fold", "first second: part third", reject);
        everySplit("X-Fold:\r\n \tvalue\r\n", "X-Fold", "value", reject);
        everySplit("X-Fold: first \t\r\n \tsecond\r\n", "X-Fold", "first second", reject);
    }

    @Test
    public void foldedFramingValueIsInterpretedOnlyAfterUnfolding() throws Throwable {
        boolean reject = this.request && StringUtils.equals(this.version, "HTTP/1.1");
        String fields = "Host: example.test\r\nContent-Length:\r\n\t0\r\n\r\n";
        verifyEverySplit(initialLine() + fields, "Content-Length", "0", reject, 8192);
        verifyEverySplit(initialLine() + "Host: example.test\r\nContent-Length: 0\r\n 1\r\n\r\n", null, null, true, 8192);
    }

    @Test
    public void foldedLinesCannotCreateAdditionalFields() throws Throwable {
        boolean reject = this.request && StringUtils.equals(this.version, "HTTP/1.1");
        everySplit("X-Fold: first\r\n Content-Length: 99\r\n", "X-Fold", "first Content-Length: 99", reject);
    }

    @Test
    public void foldingWhitespaceCountsAgainstTheWireLimit() throws Throwable {
        String fields = "Host: example.test\r\nX-Fold: value\r\n" + " ".repeat(65) + "\r\nContent-Length: 0\r\n\r\n";
        verifyEverySplit(initialLine() + fields, null, null, true, 64);
    }

    private void everySplit(String fields, String name, String value, boolean reject) throws Throwable {
        verifyEverySplit(initialLine() + "Host: example.test\r\n" + fields + "Content-Length: 0\r\n\r\n", name, value, reject, 8192);
    }

    private void verifyEverySplit(String wire, String name, String value, boolean reject, int limit) throws Throwable {
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = open(neta, limit);
                List<HttpObject> out = new ArrayList<>();
                List<HttpObject> replies = new ArrayList<>();

                try {
                    out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(0, split))));
                    replies.addAll(receiveAndOutBound(pipe));
                    if (split < wire.length() && pipe.channelInboundErrors().isEmpty() && replies.isEmpty()) {
                        out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(split))));
                        replies.addAll(receiveAndOutBound(pipe));
                    }
                    String label = "split=" + split + ", wire=" + wire.replace("\r", "\\r").replace("\n", "\\n");
                    if (reject) {
                        assertTrue(out.isEmpty(), label);
                        if (this.request) {
                            assertEquals(1, replies.size(), label);
                            int status = ((HttpResponse) replies.get(0)).status().code();
                            assertEquals(limit == 64 ? 431 : 400, status, label);
                        } else {
                            assertFalse(pipe.channelInboundErrors().isEmpty(), label);
                        }
                    } else {
                        assertTrue(replies.isEmpty(), label);
                        assertTrue(pipe.channelInboundErrors().isEmpty(), label + " errors=" + pipe.channelInboundErrors());
                        assertEquals(1, out.size(), label);
                        HttpHeaders full = (HttpHeaders) out.get(0);
                        assertEquals(value, full.getString(name), label);
                        assertEquals("0", full.getString("Content-Length"), label);
                        assertEquals(0, ((HttpContent) full).content().readableBytes(), label);
                    }
                } finally {
                    free(out);
                    free(replies);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private VirtualPipe open(NetManager neta, int limit) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ProtoConfig bounded = new ProtoConfig();
            bounded.setRcvSlotSize(1);
            ctx.addLastDecoder("decode", bounded, this.request ? new HttpRequestDecoder(4096, limit, 8192) : new HttpResponseDecoder(4096, limit, 8192));
            ctx.addLastDecoder("aggregate", bounded, this.request ? new HttpRequestAggregator() : new HttpResponseAggregator());
        }, this.request ? VrtSoConfig.asServer() : VrtSoConfig.asClient());
    }

    private String initialLine() {
        return this.request ? "GET /fields " + this.version + "\r\n" : this.version + " 200 OK\r\n";
    }

    private static ByteBuf bytes(String value) {
        return ByteBuf.wrap(value.getBytes(StandardCharsets.ISO_8859_1));
    }
}
