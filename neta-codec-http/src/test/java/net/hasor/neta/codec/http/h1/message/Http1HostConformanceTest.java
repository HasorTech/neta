/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.message;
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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "version={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1HostConformanceTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { HttpVersion.HTTP_1_0 }, new Object[] { HttpVersion.HTTP_1_1 });
    }

    private final HttpVersion version;

    public Http1HostConformanceTest(HttpVersion version) {
        this.version = version;
    }

    @Test
    public void missingHostDependsOnTheRequestVersionNotTargetForm() throws Throwable {
        for (String target : new String[] { "/", "http://example.test/path", "*" }) {
            everySplit(target, "", null, this.version == HttpVersion.HTTP_1_1);
        }
    }

    @Test
    public void namesPortsAndEmptyAuthorityFollowTheHostGrammar() throws Throwable {
        for (String value : new String[] { "", "example.test", "EXAMPLE.test.", "127.0.0.1", "name_with_underscore", "a!$&'()*+,;=~._-z", "%41.example", "a%2fb", "example.test:", "example.test:0", "example.test:00080", "example.test:65535", "example.test:65536", "example.test:999999999999999999999", ":80" }) {
            everySplit("/", "hOsT: \t" + value + " \t\r\n", value, false);
        }
    }

    @Test
    public void ipv6AndFutureLiteralsKeepTheirBrackets() throws Throwable {
        for (String value : new String[] { "[::]", "[::1]", "[1:2:3:4:5:6:7:8]", "[2001:db8::1]:443", "[::ffff:192.0.2.1]:80", "[v1.example:address]", "[VfF.a!$&'()*+,;=:]:8080" }) {
            everySplit("/", "Host: " + value + "\r\n", value, false);
        }
    }

    @Test
    public void invalidAuthorityNeverCompletesARequest() throws Throwable {
        for (String value : new String[] { "user@example.test", "example.test/path", "example.test?query", "example.test#fragment", "exa mple", "exa\tmple", "a\\b", "example.test:abc", "example.test:+80", "example.test:-1", "example.test:80:90", "2001:db8::1", "a%", "a%0", "a%xy", "\u0080", "\u00ff", "\"example.test\"", "[::1", "::1]", "[]", "[127.0.0.1]", "[:::]", "[1:2:3:4:5:6:7]", "[1:2:3:4:5:6:7:8:9]", "[::ffff:192.0.02.1]", "[::ffff:256.0.2.1]", "[::1]suffix", "[::1]:abc", "[fe80::1%eth0]", "[fe80::1%25eth0]", "[v.example]", "[v1.]", "[vG.example]", "[v1.a%20b]", "[v1.a/b]" }) {
            everySplit("/", "Host: " + value + "\r\n", null, true);
        }
    }

    @Test
    public void duplicateHostsAreRejectedEvenWhenIdenticalOrTargetIsAbsolute() throws Throwable {
        for (String target : new String[] { "/", "http://example.test/path" }) {
            for (String second : new String[] { "first.test", "second.test", "" }) {
                everySplit(target, "Host: first.test\r\nX-Between: v\r\nhOsT: " + second + "\r\n", null, true);
            }
        }
    }

    @Test
    public void hostTrackingResetsAcrossPersistentRequestsAndCannotBeRepairedByTrailers() throws Throwable {
        autoCloseNeta(neta -> {
            VirtualPipe pipe = open(neta);
            List<HttpObject> out = new ArrayList<>();
            List<HttpObject> replies = new ArrayList<>();

            try {
                String first = wire("/first", "Host: first.test\r\nConnection: keep-alive\r\n");
                String second = wire("/second", "Host: second.test\r\nConnection: keep-alive\r\n");
                out.addAll(receiveAndIntBound(pipe, bytes(first + second)));

                assertEquals(2, out.size());
                assertEquals("first.test", ((FullHttpRequest) out.get(0)).getString("Host"));
                assertEquals("second.test", ((FullHttpRequest) out.get(1)).getString("Host"));

                free(out);
                out.clear();
                out.addAll(receiveAndIntBound(pipe, bytes(wire("/missing", ""))));
                replies.addAll(receiveAndOutBound(pipe));
                if (this.version == HttpVersion.HTTP_1_1) {
                    assertTrue(out.isEmpty());
                    assertBadReply(replies, "missing Host after valid requests");
                } else {
                    assertEquals(1, out.size());
                    assertTrue(replies.isEmpty());
                }
            } finally {
                free(out);
                free(replies);
                pipe.channel().closeNow();
            }
        });
        if (this.version == HttpVersion.HTTP_1_1) {
            verifyEverySplit("POST /trailers HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nHost: late.test\r\n\r\n", null, true);
        }
    }

    private void everySplit(String target, String fields, String value, boolean invalid) throws Throwable {
        verifyEverySplit(wire(target, fields), value, invalid);
    }

    private void verifyEverySplit(String wire, String expectedHost, boolean invalid) throws Throwable {
        autoCloseNeta(neta -> {
            for (int split = 0; split <= wire.length(); split++) {
                VirtualPipe pipe = open(neta);
                List<HttpObject> out = new ArrayList<>();
                List<HttpObject> replies = new ArrayList<>();

                try {
                    out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(0, split))));
                    replies.addAll(receiveAndOutBound(pipe));
                    if (replies.isEmpty()) {
                        out.addAll(receiveAndIntBound(pipe, bytes(wire.substring(split))));
                        replies.addAll(receiveAndOutBound(pipe));
                    }
                    String label = "split=" + split + ", " + wire;
                    if (invalid) {
                        assertTrue(out.isEmpty(), label);
                        assertBadReply(replies, label);
                    } else {
                        assertTrue(pipe.channelInboundErrors().isEmpty(), label + " errors=" + pipe.channelInboundErrors());
                        assertTrue(replies.isEmpty(), label);
                        assertEquals(1, out.size(), label);
                        assertEquals(expectedHost, ((FullHttpRequest) out.get(0)).getString("Host"), label);
                    }
                } finally {
                    free(out);
                    free(replies);
                    pipe.channel().closeNow();
                }
            }
        });
    }

    private static void assertBadReply(List<HttpObject> replies, String label) {
        assertEquals(1, replies.size(), label);
        assertEquals(400, ((HttpResponse) replies.get(0)).status().code(), label);
    }

    private VirtualPipe open(NetManager neta) throws Throwable {
        return openVirtualPipe(neta, ctx -> {
            ProtoConfig bounded = new ProtoConfig();
            bounded.setRcvSlotSize(1);
            ctx.addLastDecoder("decode", bounded, new HttpRequestDecoder());
            ctx.addLastDecoder("aggregate", bounded, new HttpRequestAggregator());
        }, VrtSoConfig.asServer());
    }

    private String wire(String target, String fields) {
        return (StringUtils.equals(target, "*") ? "OPTIONS " : "GET ") + target + " " + this.version.text() + "\r\n" + fields + "Content-Length: 0\r\n\r\n";
    }

    private static ByteBuf bytes(String wire) {
        return ByteBuf.wrap(wire.getBytes(StandardCharsets.ISO_8859_1));
    }
}
