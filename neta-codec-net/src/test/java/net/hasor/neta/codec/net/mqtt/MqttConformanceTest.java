/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.net.mqtt.message.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static net.hasor.neta.codec.net.mqtt.MqttTestSupport.assertWire;
import static net.hasor.neta.codec.net.mqtt.MqttTestSupport.wire;
import static org.junit.jupiter.api.Assertions.*;

class MqttConformanceTest {
    private final ProtoQueue<ByteBuf>     bytes    = new ProtoQueue<>(4);
    private final ProtoQueue<MqttMessage> messages = new ProtoQueue<>(4);
    private final MqttDecoder             decoder  = new MqttDecoder(MqttVersion.MQTT_5);
    private final MqttEncoder             encoder  = new MqttEncoder(MqttVersion.MQTT_5);

    @AfterEach
    void release() throws Throwable {
        this.bytes.clearAndRelease();
        this.messages.clearAndRelease();
    }

    private MqttMessage decode(String hex) throws Throwable {
        this.bytes.offerMessage(wire(hex));
        this.decoder.onMessage(null, this.bytes, this.messages);
        return this.messages.peekMessage();
    }

    private void encode(String hex) throws Throwable {
        this.encoder.onMessage(null, this.messages, this.bytes);
        assertWire(hex, this.bytes.peekMessage());
    }

    @ParameterizedTest
    @CsvSource({ "1,         30 06 00 01 61 02 0B 01", "128,       30 07 00 01 61 03 0B 80 01", "16384,     30 08 00 01 61 04 0B 80 80 01", "268435455, 30 09 00 01 61 05 0B FF FF FF 7F" })
    void subscriptionIdentifierDeterminesActualPropertyAndFrameLengths(int value, String hex) throws Throwable {
        MqttMessage message = decode(hex);
        assertEquals(value, message.getProperties().getInteger(MqttProperties.SUBSCRIPTION_IDENTIFIER));
        assertEquals(hex.split(" ").length - 2, message.getFixedHeader().remainingLength());
        encode(hex);
    }

    @Test
    void matchingSubscriptionsKeepOrderAndDuplicates() throws Throwable {
        String hex = "30 0B 00 01 61 07 0B 01 0B 80 01 0B 01";
        MqttProperties properties = decode(hex).getProperties();
        assertEquals(List.of(1, 128, 1), properties.getSubscriptionIdentifiers());
        encode(hex);
    }

    @Test
    void maximumSessionExpiryIsUnsigned() throws Throwable {
        String hex = "20 08 00 00 05 11 FF FF FF FF";
        assertEquals(4294967295L, decode(hex).getProperties().getUnsignedInt(MqttProperties.SESSION_EXPIRY_INTERVAL));
        encode(hex);
    }

    @Test
    void mqtt5AllowsBinaryPasswordWithoutUserName() throws Throwable {
        String hex = "10 12 00 04 4D 51 54 54 05 42 00 00 00 00 01 61 00 02 FF 00";
        var connect = assertInstanceOf(MqttConnectMessage.class, decode(hex));
        assertNull(connect.getUserName());
        assertArrayEquals(new byte[] { -1, 0 }, connect.getPassword());
        assertFalse(connect.toString().contains("[-1, 0]"));
        encode(hex);
    }

    @Test
    void unsuccessfulConnAckCanExplainTheReason() throws Throwable {
        String hex = "20 07 00 87 04 1F 00 01 78";
        var ack = assertInstanceOf(MqttConnAckMessage.class, decode(hex));
        assertEquals(MqttReasonCode.NOT_AUTHORIZED, ack.getReasonCode());
        assertEquals("x", ack.getProperties().getString(MqttProperties.REASON_STRING));
        encode(hex);
    }

    @Test
    void normalDisconnectWithPropertiesCarriesZero() throws Throwable {
        String hex = "E0 06 00 04 1F 00 01 78";
        var message = assertInstanceOf(MqttDisconnectMessage.class, decode(hex));
        assertEquals(MqttReasonCode.NORMAL_DISCONNECTION, message.getReasonCode());
        encode(hex);
    }

    @Test
    void authSuccessCanOmitTheWholeVariableHeader() throws Throwable {
        var auth = assertInstanceOf(MqttAuthMessage.class, decode("F0 00"));
        assertEquals(MqttReasonCode.SUCCESS, auth.getReasonCode());
        encode("F0 00");
    }

    @Test
    void aliasAllowsOmittingTheTopicName() throws Throwable {
        String hex = "30 06 00 00 03 23 00 01";
        var publish = assertInstanceOf(MqttPublishMessage.class, decode(hex));
        assertEquals("", publish.getTopic());
        encode(hex);
    }

    @Test
    void sharedFilterAllowsAGroupAndWildcards() throws Throwable {
        String hex = "82 12 00 01 00 00 0C 24 73 68 61 72 65 2F 67 2F 61 2F 2B 21";
        var subscribe = assertInstanceOf(MqttSubscribeMessage.class, decode(hex));
        assertEquals("$share/g/a/+", subscribe.getSubscriptions().get(0).getTopic());
        encode(hex);
    }

    @ParameterizedTest
    @ValueSource(strings = { "C0 80 00",                         // 非最短 Remaining Length
            "20 04 00 00 80 00",               // 非最短 Property Length
            "20 03 01 87 00",                  // 拒绝连接不能恢复会话
            "20 03 00 10 00",                  // PUBACK 原因码用在 CONNACK
            "20 05 00 00 02 24 02",            // Maximum QoS 只能为 0 或 1
            "20 06 00 00 03 21 00 00",         // Receive Maximum 不能为 0
            "20 08 00 00 05 27 00 00 00 00",   // Maximum Packet Size 不能为 0
            "20 07 00 00 04 25 01 25 00",      // 重复单值属性
            "30 03 00 00 00",                  // 空主题没有别名
            "30 04 00 01 23 00",               // 主题名带通配符
            "30 06 00 00 03 23 00 00",         // Topic Alias 不能为 0
            "30 06 00 01 61 02 0B 00",         // 订阅标识符为 0
            "30 06 00 01 61 02 01 02",         // Payload Format Indicator 非布尔
            "30 07 00 01 61 03 0B 81 00",      // 非最短订阅标识符
            "30 08 00 01 61 04 08 00 01 2B",   // Response Topic 带通配符
            "40 03 00 01 92",                  // PUBCOMP 原因码用在 PUBACK
            "62 03 00 01 10",                  // PUBREC 原因码用在 PUBREL
            "82 07 00 01 00 00 01 61 30",      // 保留的 Retain Handling
            "82 0B 00 01 04 0B 01 0B 02 00 01 61 00", "82 10 00 01 00 00 0A 24 73 68 61 72 65 2F 67 2F 61 04", // 共享订阅禁止 No Local
            "90 03 00 01 00",                  // SUBACK 无返回码
            "90 04 00 01 00 03",               // 不支持的授权 QoS
            "A2 08 00 01 00 00 03 23 2F 61",   // # 后面还有层级
            "B0 03 00 01 00",                  // UNSUBACK 无返回码
            "B0 04 00 01 00 01",               // UNSUBACK 不能授予 QoS
            "E0 01 01",                        // 0x01 不是正常断开
            "F0 02 18 00"                      // 继续认证缺少认证方法
    })
    void rejectsInvalidMqtt5Packet(String hex) {
        assertThrows(MqttException.class, () -> decode(hex));
        assertFalse(this.messages.hasMore());
    }

    @Test
    void truncatedPropertyCannotBorrowBytesFromNextPacket() throws Throwable {
        assertThrows(MqttException.class, () -> decode("30 05 00 01 61 03 0B C0 00"));
        this.decoder.onMessage(null, this.bytes, this.messages);
        assertEquals(MqttMessageType.PINGREQ, this.messages.peekMessage().getMessageType());
    }

    @Test
    void invalidConnectDoesNotCommitNewVersion() throws Throwable {
        // MQTT 3.1.1 CONNECT 后多出一个字节，不能把原有的 MQTT 5 解析器切到 3.1.1。
        assertThrows(MqttException.class, () -> decode("10 0E 00 04 4D 51 54 54 04 02 00 00 00 01 61 FF"));
        assertInstanceOf(MqttAuthMessage.class, decode("F0 00"));
    }

    @ParameterizedTest
    @ValueSource(ints = { -1, 0, 65536 })
    void invalidPacketIdCannotBeTruncatedOnWrite(int packetId) {
        var ack = new MqttPubAckMessage();
        ack.setPacketId(packetId);
        this.messages.offerMessage(ack);
        assertThrows(MqttException.class, () -> this.encoder.onMessage(null, this.messages, this.bytes));
        assertEquals(0, ack.refCnt());
        assertFalse(this.bytes.hasMore());
    }

    @Test
    void encoderRejectsPropertyFromAnotherPacketAndReleasesPayload() {
        var publish = new MqttPublishMessage();
        publish.setTopic("a");
        ByteBuf payload = wire("01");
        publish.setPayload(payload);
        MqttProperties properties = new MqttProperties();
        properties.setInteger(MqttProperties.SERVER_KEEP_ALIVE, 10);
        publish.setProperties(properties);
        this.messages.offerMessage(publish);
        assertThrows(MqttException.class, () -> this.encoder.onMessage(null, this.messages, this.bytes));
        assertEquals(0, payload.refCnt());
        assertFalse(this.bytes.hasMore());
    }

    @Test
    void mqtt311EncoderRejectsAuth() {
        var auth = new MqttAuthMessage();
        this.messages.offerMessage(auth);
        assertThrows(MqttException.class, () -> new MqttEncoder().onMessage(null, this.messages, this.bytes));
    }

    @Test
    void encoderChecksUtf8BytesRatherThanJavaStringLength() {
        var message = new MqttPublishMessage();
        message.setTopic("温".repeat(21846));
        this.messages.offerMessage(message);
        assertThrows(MqttException.class, () -> this.encoder.onMessage(null, this.messages, this.bytes));
    }

    @Test
    void mqtt5OptionsAreIndependentBits() throws Throwable {
        var entry = new MqttSubscribeMessage.Entry();
        entry.setTopic("a");
        entry.setRetainHandling(2);
        entry.setNoLocal(true);
        entry.setRetainAsPublished(true);
        entry.setQos(MqttQoS.AT_LEAST_ONCE);
        var request = new MqttSubscribeMessage();
        request.setPacketId(1);
        request.getSubscriptions().add(entry);
        this.messages.offerMessage(request);
        encode("82 07 00 01 00 00 01 61 2D");

        this.decoder.onMessage(null, this.bytes, this.messages);
        var decoded = assertInstanceOf(MqttSubscribeMessage.class, this.messages.peekMessage());
        var options = decoded.getSubscriptions().get(0);
        assertEquals(2, options.getRetainHandling());
        assertTrue(options.isNoLocal());
        assertTrue(options.isRetainAsPublished());
        assertEquals(MqttQoS.AT_LEAST_ONCE, options.getQos());
    }

    @Test
    void mqtt311RejectsSessionPresentOnFailure() {
        this.bytes.offerMessage(wire("20 02 01 05"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, this.bytes, this.messages));
    }

    @Test
    void mqtt311CannotEncodeSessionPresentOnFailure() {
        var ack = new MqttConnAckMessage();
        ack.setReasonCode(MqttReasonCode.NOT_AUTHORIZED);
        ack.setSessionPresent(true);
        this.messages.offerMessage(ack);
        assertThrows(MqttException.class, () -> new MqttEncoder().onMessage(null, this.messages, this.bytes));
    }

    @Test
    void mqtt311RejectsPasswordWithoutUserName() {
        this.bytes.offerMessage(wire("10 11 00 04 4D 51 54 54 04 42 00 00 00 01 61 00 02 FF 00"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, this.bytes, this.messages));
    }

    @Test
    void willPropertiesAreSeparateFromConnectProperties() throws Throwable {
        String hex = "10 1A 00 04 4D 51 54 54 05 06 00 00 00 00 01 61 05 18 00 00 00 05 00 01 62 00 01 FF";
        var message = assertInstanceOf(MqttConnectMessage.class, decode(hex));
        assertTrue(message.getProperties().isEmpty());
        assertEquals(5L, message.getWillProperties().getUnsignedInt(MqttProperties.WILL_DELAY_INTERVAL));
        assertEquals("b", message.getWillTopic());
        assertArrayEquals(new byte[] { -1 }, message.getWillPayload());
        encode(hex);
    }

    @Test
    void replacingAnOwnedPayloadReleasesOnlyThePreviousReference() {
        ByteBuf first = wire("01");
        ByteBuf second = wire("02");
        var message = new MqttPublishMessage();
        message.setPayload(first);
        message.setPayload(second);
        message.setPayload(second);
        assertEquals(0, first.refCnt());
        assertEquals(1, second.refCnt());
        message.release();
        assertEquals(0, second.refCnt());
    }

    @Test
    void emptyClientIdentifierNeedsCleanSessionOnMqtt311Output() {
        var connect = new MqttConnectMessage();
        this.messages.offerMessage(connect);
        var error = assertThrows(MqttException.class, () -> new MqttEncoder().onMessage(null, this.messages, this.bytes));
        assertEquals(MqttReasonCode.CLIENT_IDENTIFIER_NOT_VALID, error.getReasonCode());
    }

    @Test
    void mqtt5ConnectRequiresMinimalLengthEvenWithLegacyDefault() {
        this.bytes.offerMessage(wire("10 8E 00 00 04 4D 51 54 54 05 02 00 00 00 00 01 61"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, this.bytes, this.messages));
    }

    // MQTT 5 §2.2.2：用独立字节串验证每个属性至少一种合法位置和数据类型。
    @ParameterizedTest
    @CsvSource({ "1,  30 06 00 01 61 02 01 01", "2,  30 09 00 01 61 05 02 00 00 00 0A", "3,  30 08 00 01 61 04 03 00 01 62", "8,  30 08 00 01 61 04 08 00 01 62", "9,  30 08 00 01 61 04 09 00 01 FF", "11, 30 06 00 01 61 02 0B 7F", "17, 20 08 00 00 05 11 00 00 00 01", "18, 20 07 00 00 04 12 00 01 61", "19, 20 06 00 00 03 13 00 1E", "21, F0 06 18 04 15 00 01 61", "22, F0 0A 18 08 15 00 01 61 16 00 01 FF", "23, 10 10 00 04 4D 51 54 54 05 02 00 00 02 17 01 00 01 61", "24, 10 1A 00 04 4D 51 54 54 05 06 00 00 00 00 01 61 05 18 00 00 00 01 00 01 62 00 01 FF",
            "25, 10 10 00 04 4D 51 54 54 05 02 00 00 02 19 01 00 01 61", "26, 20 07 00 00 04 1A 00 01 61", "28, E0 06 9C 04 1C 00 01 61", "31, E0 06 80 04 1F 00 01 61", "33, 20 06 00 00 03 21 FF FF", "34, 20 06 00 00 03 22 00 00", "35, 30 07 00 01 61 03 23 00 01", "36, 20 05 00 00 02 24 01", "37, 20 05 00 00 02 25 01", "38, 30 0B 00 01 61 07 26 00 01 61 00 01 62", "39, 20 08 00 00 05 27 00 00 04 00", "40, 20 05 00 00 02 28 00", "41, 20 05 00 00 02 29 01", "42, 20 05 00 00 02 2A 01" })
    void propertyWireEncoding(int propertyId, String hex) throws Throwable {
        MqttMessage message = decode(hex);
        MqttProperties properties = propertyId == MqttProperties.WILL_DELAY_INTERVAL ? ((MqttConnectMessage) message).getWillProperties() : message.getProperties();
        assertTrue(properties.contains(propertyId));
        encode(hex);
    }
}
