/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.TooLongFrameException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static java.nio.charset.StandardCharsets.UTF_8;
import static net.hasor.neta.codec.json.JsonTokenType.*;
import static org.junit.jupiter.api.Assertions.*;

class JsonCodecTest {
    @Test
    void nestedPathsSurviveArrayAndObjectBoundaries() {
        String json = "{\"users\":[[{\"0\":{\"name\":\"Tom\"}}],[],[false,null,{},-0.50E+2]]}";
        var events = decode(new JsonDecoder(), json);
        assertEquals(List.of("$", "$.users", "$.users", "$.users[0]", "$.users[0][0]", "$.users[0][0]['0']", "$.users[0][0]['0']", "$.users[0][0]['0'].name", "$.users[0][0]['0'].name", "$.users[0][0]['0']", "$.users[0][0]", "$.users[0]", "$.users[1]", "$.users[1]", "$.users[2]", "$.users[2][0]", "$.users[2][1]", "$.users[2][2]", "$.users[2][2]", "$.users[2][3]", "$.users[2]", "$.users", "$"), events.stream().map(e -> e.getPath().toString()).toList());
        assertSame(events.get(1).getPath(), events.get(21).getPath());
        assertEquals("Tom", events.get(8).getValue());
        assertEquals(Boolean.FALSE, events.get(15).getValue());
        assertNull(events.get(16).getValue());
        assertEquals("-0.50E+2", events.get(19).getValue());
        assertEquals(json, encode(events));
    }

    @Test
    void oneByteInputSplitsUtf8EscapesAndSurrogatePairs() {
        var events = decode(new JsonDecoder(2), "{\"中\\u6587\":\"你😀\\uD83D\\uDE03\\n\\b\\f\\r\\t\\/\\\\\\\"\"}");
        assertEquals(START_STRING, events.get(2).getType());
        assertEquals(END_STRING, events.get(events.size() - 2).getType());
        StringBuilder value = new StringBuilder();
        for (JsonToken token : events.subList(2, events.size() - 1)) {
            assertSame(events.get(1).getPath(), token.getPath());
            assertEquals("/中文", token.getPath().toPointer());
            if (token.getType() == STRING_CONTENT) {
                String content = (String) token.getValue();
                assertFalse(Character.isLowSurrogate(content.charAt(0)));
                assertFalse(Character.isHighSurrogate(content.charAt(content.length() - 1)));
                value.append(content);
            }
        }
        assertEquals("你😀😃\n\b\f\r\t/\\\"", value.toString());
        assertEquals(value.toString(), decode(new JsonDecoder(), encode(events)).get(2).getValue());
    }

    @Test
    void chunkIsAvailableBeforeTheClosingQuoteAndTheNextSlotResumesAtTheSameByte() {
        var reader = new JsonDecoder(4);
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<JsonToken>(1);
        ByteBuf first = buf("\"abcde");
        src.offerMessage(first);
        try {
            reader.onMessage(null, src, dst);
            assertSame(first, src.peekMessage());
            assertEquals(1, first.readableBytes());
            reader.onMessage(null, src, dst);
            assertEquals(1, first.readableBytes());
            assertEquals(START_STRING, dst.takeMessage().getType());
            reader.onMessage(null, src, dst);
            assertEquals("abcd", dst.takeMessage().getValue());
            reader.onMessage(null, src, dst);
            assertEquals(0, first.refCnt());
            assertFalse(dst.hasMore());

            src.offerMessage(buf("\""));
            reader.onMessage(null, src, dst);
            assertEquals("e", dst.takeMessage().getValue());
            reader.onMessage(null, src, dst);
            assertEquals(END_STRING, dst.takeMessage().getType());
        } finally {
            src.clearAndRelease();
        }
    }

    @Test
    void encoderResumesInsideOneLargeStringWithoutLosingEscapes() {
        String content = ("a".repeat(8190) + "😀\\\"").repeat(4);
        var events = List.of(new JsonToken(VALUE_STRING, JsonPath.ROOT, content));
        String encoded = encode(events);
        assertEquals(content, decode(new JsonDecoder(50000), encoded).get(0).getValue());
    }

    @Test
    void rootNumbersWaitForAnOrderedEndInsteadOfAnEmptyPass() {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<JsonToken>(2);
        var decoder = new JsonDecoder();
        src.offerMessage(buf("-42"));
        decoder.onMessage(null, src, dst);
        decoder.onMessage(null, src, dst);
        assertFalse(dst.hasMore());
        src.offerMessage(ByteBuf.LAST);
        decoder.onMessage(null, src, dst);
        assertEquals("-42", dst.takeMessage().getValue());
        src.offerMessage(ByteBuf.last(buf("7")));
        decoder.onMessage(null, src, dst);
        assertEquals("7", dst.takeMessage().getValue());
    }

    @Test
    void inputCloseDrainsLastNumberAfterSingleSlotRecovery() throws Throwable {
        try (var neta = new NetManager()) {
            var config = VrtSoConfig.asServer();
            config.setRcvSlotSize(1);
            var received = new ArrayList<JsonToken>();
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> received.add((JsonToken) p.getData()));
            var address = new VrtSocketAddress(1);
            VrtChannel channel = (VrtChannel) neta.connectSync(address, ctx -> ctx.nextDuplex(new JsonDuplex()), config);
            channel.receiveData(buf("[true,false] 123"));
            channel.notifyInputClosed();
            assertEquals(List.of(START_ARRAY, VALUE_TRUE, VALUE_FALSE, END_ARRAY, VALUE_NUMBER), received.stream().map(JsonToken::getType).toList());
            assertEquals("123", received.get(4).getValue());
        }
    }

    @Test
    void duplexUsesIndependentReadAndWriteState() throws Throwable {
        try (var neta = new NetManager()) {
            var address = new VrtSocketAddress(2);
            ProtoInitializer init = ctx -> ctx.nextDuplex(new JsonDuplex());
            VrtChannel channel = (VrtChannel) neta.connectSync(address, init, VrtSoConfig.asServer());
            assertEquals(1, channel.receiveDataAndReturning(buf("[\"abc")).length);
            var result = channel.sendDataAndReturning(new JsonToken(VALUE_TRUE, JsonPath.ROOT));
            try (ByteBuf output = (ByteBuf) result[0]) {
                assertEquals("true", output.getString(0, output.readableBytes(), UTF_8));
            }
            Object[] tokens = channel.receiveDataAndReturning(buf("d\"]"));
            assertEquals("abcd", ((JsonToken) tokens[0]).getValue());
            assertEquals(END_ARRAY, ((JsonToken) tokens[1]).getType());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "true false", "{}\n[]", "123 456", "\"a\" \"b\"", "null\ntrue" })
    void successiveDocumentsUseWhitespace(String input) {
        assertEquals(input.replace(' ', '\n'), encode(decode(new JsonDecoder(), input)));
    }

    @ParameterizedTest
    @ValueSource(strings = { "[1,]", "[,1]", "[1 2]", "[}", "{]", "{}{}", "{\"a\"}", "{\"a\":}", "{\"a\":1,}", "{\"a\":1 \"b\":2}", "{42:1}", "truefalse", "+1", "01", "1.", "1e-", "-", "\"\\uDE00\"", "\"\\uD800a\"", "\"\\w\"", "\"\n\"", "null,", "nul", "{\"a\":1", "\"abc" })
    void rejectsMalformedAndTruncatedInput(String json) {
        assertThrows(BadFrameException.class, () -> decode(new JsonDecoder(2), json));
    }

    @ParameterizedTest
    @ValueSource(strings = { "22c022", "22c18022", "22eda08022", "22e0808022", "22f490808022", "22e282" })
    void invalidUtf8IsNotReplaced(String hex) {
        var bytes = java.util.HexFormat.of().parseHex(hex);
        assertThrows(BadFrameException.class, () -> decode(new JsonDecoder(), bytes));
    }

    @ParameterizedTest
    @ValueSource(strings = { "[[[]]]", "{\"abc\":1}", "123" })
    void limitsApplyAcrossInputChunks(String json) {
        assertThrows(TooLongFrameException.class, () -> decode(new JsonDecoder(1, 2, 2, 2), json));
    }

    @Test
    void encoderRejectsMismatchedArrayIndex() {
        var events = List.of(new JsonToken(START_ARRAY, JsonPath.ROOT), new JsonToken(VALUE_NULL, JsonPath.ROOT.index(1)));
        assertThrows(BadFrameException.class, () -> encode(events));
    }

    @Test
    void encoderRejectsNumberInjection() {
        var token = new JsonToken(VALUE_NUMBER, JsonPath.ROOT, "1,true");
        assertThrows(BadFrameException.class, () -> encode(List.of(token)));
    }

    private static List<JsonToken> decode(JsonDecoder reader, String json) {
        return decode(reader, json.getBytes(UTF_8));
    }

    private static List<JsonToken> decode(JsonDecoder reader, byte[] bytes) {
        var src = new ProtoQueue<ByteBuf>(1);
        var dst = new ProtoQueue<JsonToken>(1);
        var tokens = new ArrayList<JsonToken>();
        try {
            for (int i = 0; i <= bytes.length; i++) {
                src.offerMessage(i == bytes.length ? ByteBuf.LAST : ByteBuf.wrap(new byte[] { bytes[i] }));
                while (src.hasMore()) {
                    reader.onMessage(null, src, dst);
                    if (dst.hasMore()) {
                        tokens.add(dst.takeMessage());
                    }
                }
            }
            return tokens;
        } finally {
            src.clearAndRelease();
        }
    }

    private static String encode(List<JsonToken> events) {
        var writer = new JsonEncoder();
        var src = new ProtoQueue<JsonToken>(1);
        var dst = new ProtoQueue<ByteBuf>(1);
        var output = new ByteArrayOutputStream();
        for (JsonToken event : events) {
            src.offerMessage(event);
            while (src.hasMore()) {
                writer.onMessage(null, src, dst);
                if (dst.hasMore()) {
                    ByteBuf chunk = dst.takeMessage();
                    try {
                        byte[] data = new byte[chunk.readableBytes()];
                        chunk.readBytes(data);
                        output.writeBytes(data);
                    } finally {
                        chunk.release();
                    }
                }
            }
        }
        return output.toString(UTF_8);
    }

    private static ByteBuf buf(String json) {
        return ByteBuf.wrap(json.getBytes(UTF_8));
    }
}
