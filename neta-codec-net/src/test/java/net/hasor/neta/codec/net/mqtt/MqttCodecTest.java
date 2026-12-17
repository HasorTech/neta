/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.net.mqtt.message.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.codec.net.mqtt.MqttTestSupport.assertWire;
import static net.hasor.neta.codec.net.mqtt.MqttTestSupport.wire;
import static org.junit.jupiter.api.Assertions.*;

class MqttCodecTest {
    private final ProtoQueue<ByteBuf>     input  = new ProtoQueue<>(8);
    private final ProtoQueue<MqttMessage> output = new ProtoQueue<>(8);

    @AfterEach
    void release() throws Throwable {
        input.clearAndRelease();
        output.clearAndRelease();
    }

    private final MqttDecoder decoder = new MqttDecoder();

    private MqttMessage decodeOne(String hex) throws Throwable {
        input.clearAndRelease();
        output.clearAndRelease();
        input.offerMessage(wire(hex));
        decoder.onMessage(null, input, output);
        return output.peekMessage();
    }

    // ---------------------------------------------------------------- CONNECT

    @Test
    void connectVector311() throws Throwable {
        // Specification 3.1.2.1 example: MQTT/4, clean session, keep alive 10, client id "abc".
        MqttMessage message = decodeOne("10 0F 00 04 4D 51 54 54 04 02 00 0A 00 03 61 62 63");
        assertInstanceOf(MqttConnectMessage.class, message);
        MqttConnectMessage connect = (MqttConnectMessage) message;
        assertEquals(MqttVersion.MQTT_3_1_1, connect.getVersion());
        assertEquals("abc", connect.getClientId());
        assertTrue(connect.isCleanSession());
        assertFalse(connect.hasWill());
        assertEquals(10, connect.getKeepAlive());
        assertNull(connect.getUserName());
        assertNull(connect.getPassword());
    }

    @Test
    void connectVector31() throws Throwable {
        // MQTT 3.1: protocol name MQIsdp, protocol level 3.
        MqttMessage message = decodeOne("10 11 00 06 4D 51 49 73 64 70 03 02 00 0A 00 03 61 62 63");
        MqttConnectMessage connect = (MqttConnectMessage) message;
        assertEquals(MqttVersion.MQTT_3_1, connect.getVersion());
        assertEquals("abc", connect.getClientId());
    }

    @Test
    void connectWithWillUserNameAndPassword() throws Throwable {
        // will qos 1 retain, user name "user", password "pass".
        MqttMessage message = decodeOne("10 25 00 04 4D 51 54 54 04 EE 00 0A 00 03 61 62 63"//
                + " 00 03 77 69 6C 00 03 6F 6E 65 00 04 75 73 65 72 00 04 70 61 73 73");
        MqttConnectMessage connect = (MqttConnectMessage) message;
        assertTrue(connect.hasWill());
        assertEquals("wil", connect.getWillTopic());
        assertArrayEquals(new byte[] { 'o', 'n', 'e' }, connect.getWillPayload());
        assertEquals(MqttQoS.AT_LEAST_ONCE, connect.getWillQos());
        assertTrue(connect.isWillRetain());
        assertEquals("user", connect.getUserName());
        assertArrayEquals(new byte[] { 'p', 'a', 's', 's' }, connect.getPassword());
    }

    @Test
    void connectRejectsUnknownProtocolPairs() throws Throwable {
        // MQTT/3 does not exist: name MQTT requires level 4 or 5.
        input.offerMessage(wire("10 0F 00 04 4D 51 54 54 03 02 00 0A 00 03 61 62 63"));
        MqttException e = assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
        assertEquals(MqttReasonCode.MALFORMED_PACKET, e.getReasonCode());

        input.clearAndRelease();
        output.clearAndRelease();
        // MQIsdp/4 does not exist either.
        input.offerMessage(wire("10 11 00 06 4D 51 49 73 64 70 04 02 00 0A 00 03 61 62 63"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    @Test
    void connectRejectsInvalidConnectFlags() throws Throwable {
        // Reserved flag bit 0 set.
        input.offerMessage(wire("10 0F 00 04 4D 51 54 54 04 03 00 0A 00 03 61 62 63"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));

        input.clearAndRelease();
        output.clearAndRelease();
        // Will QoS 3.
        input.offerMessage(wire("10 0F 00 04 4D 51 54 54 04 1C 00 0A 00 03 61 62 63"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    @Test
    void connectEncodesToTheVector() throws Throwable {
        MqttConnectMessage message = new MqttConnectMessage();
        message.setVersion(MqttVersion.MQTT_3_1_1);
        message.setClientId("abc");
        message.setCleanSession(true);
        message.setKeepAlive(10);
        assertEncoded("10 0F 00 04 4D 51 54 54 04 02 00 0A 00 03 61 62 63", message);

        MqttConnectMessage mqtt31 = new MqttConnectMessage();
        mqtt31.setVersion(MqttVersion.MQTT_3_1);
        mqtt31.setClientId("abc");
        mqtt31.setCleanSession(true);
        mqtt31.setKeepAlive(10);
        assertEncoded("10 11 00 06 4D 51 49 73 64 70 03 02 00 0A 00 03 61 62 63", mqtt31);
    }

    @Test
    void connectWithWillEncodesToTheVector() throws Throwable {
        MqttConnectMessage message = new MqttConnectMessage();
        message.setClientId("abc");
        message.setCleanSession(true);
        message.setWillTopic("wil");
        message.setWillPayload(new byte[] { 'o', 'n', 'e' });
        message.setWillQos(MqttQoS.AT_LEAST_ONCE);
        message.setWillRetain(true);
        message.setUserName("user");
        message.setPassword(new byte[] { 'p', 'a', 's', 's' });
        message.setKeepAlive(10);
        assertEncoded("10 25 00 04 4D 51 54 54 04 EE 00 0A 00 03 61 62 63 00 03 77 69 6C 00 03 6F 6E 65 00 04 75 73 65 72 00 04 70 61 73 73", message);
    }

    // ---------------------------------------------------------------- CONNACK

    @Test
    void connackVector311() throws Throwable {
        MqttMessage message = decodeOne("20 02 00 00");
        MqttConnAckMessage connAck = (MqttConnAckMessage) message;
        assertFalse(connAck.isSessionPresent());
        assertEquals(MqttReasonCode.SUCCESS, connAck.getReasonCode());

        input.clearAndRelease();
        output.clearAndRelease();
        connAck = (MqttConnAckMessage) decodeOne("20 02 00 05");
        assertFalse(connAck.isSessionPresent());
        assertEquals(MqttReasonCode.NOT_AUTHORIZED, connAck.getReasonCode());
    }

    @Test
    void connackEncodesToTheVector() throws Throwable {
        MqttConnAckMessage message = new MqttConnAckMessage();
        assertEncoded("20 02 00 00", message);

        MqttConnAckMessage notAuthorized = new MqttConnAckMessage();
        notAuthorized.setReasonCode(MqttReasonCode.NOT_AUTHORIZED);
        assertEncoded("20 02 00 05", notAuthorized);
    }

    @Test
    void connackRejectsReservedAckFlags() throws Throwable {
        input.offerMessage(wire("20 02 02 00"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    // ---------------------------------------------------------------- PUBLISH

    @Test
    void publishVector311() throws Throwable {
        // QoS 0.
        MqttPublishMessage qos0 = (MqttPublishMessage) decodeOne("30 07 00 03 61 2F 62 68 69");
        assertEquals("a/b", qos0.getTopic());
        assertEquals(MqttQoS.AT_MOST_ONCE, qos0.getQos());
        assertEquals(-1, qos0.getPacketId());
        assertFalse(qos0.isDup());
        assertFalse(qos0.isRetain());
        assertEquals(2, qos0.getPayload().readableBytes());
        assertArrayEquals(new byte[] { 'h', 'i' }, toBytes(qos0.getPayload()));

        input.clearAndRelease();
        output.clearAndRelease();
        // QoS 1, packet id 1.
        MqttPublishMessage qos1 = (MqttPublishMessage) decodeOne("32 09 00 03 61 2F 62 00 01 68 69");
        assertEquals(MqttQoS.AT_LEAST_ONCE, qos1.getQos());
        assertEquals(1, qos1.getPacketId());

        input.clearAndRelease();
        output.clearAndRelease();
        // DUP, QoS 2, RETAIN.
        MqttPublishMessage qos2 = (MqttPublishMessage) decodeOne("3D 09 00 03 61 2F 62 00 01 68 69");
        assertTrue(qos2.isDup());
        assertEquals(MqttQoS.EXACTLY_ONCE, qos2.getQos());
        assertTrue(qos2.isRetain());
    }

    @Test
    void publishEncodesToTheVector() throws Throwable {
        MqttPublishMessage message = new MqttPublishMessage(MqttQoS.AT_MOST_ONCE);
        message.setTopic("a/b");
        message.setPayload(ByteBuf.wrap(new byte[] { 'h', 'i' }));
        message.getPayload().markWriter();
        assertEncoded("30 07 00 03 61 2F 62 68 69", message);

        MqttPublishMessage qos2 = new MqttPublishMessage(MqttQoS.EXACTLY_ONCE);
        qos2.setTopic("a/b");
        qos2.setPacketId(1);
        qos2.setDup(true);
        qos2.setRetain(true);
        qos2.setPayload(ByteBuf.wrap(new byte[] { 'h', 'i' }));
        qos2.getPayload().markWriter();
        assertEncoded("3D 09 00 03 61 2F 62 00 01 68 69", qos2);
    }

    @Test
    void publishRejectsQos3AndDupOnQos0() throws Throwable {
        input.offerMessage(wire("36 07 00 03 61 2F 62 68 69"));
        MqttException e = assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
        assertEquals(MqttReasonCode.MALFORMED_PACKET, e.getReasonCode());

        input.clearAndRelease();
        output.clearAndRelease();
        input.offerMessage(wire("38 07 00 03 61 2F 62 68 69"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    @Test
    void publishRejectsZeroPacketId() throws Throwable {
        input.offerMessage(wire("32 09 00 03 61 2F 62 00 00 68 69"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    // ---------------------------------------------------------------- PUBACK family

    @Test
    void pubackFamilyVectors() throws Throwable {
        MqttPubAckMessage pubAck = (MqttPubAckMessage) decodeOne("40 02 00 01");
        assertEquals(1, pubAck.getPacketId());
        assertEquals(MqttReasonCode.SUCCESS, pubAck.getReasonCode());

        input.clearAndRelease();
        output.clearAndRelease();
        MqttPubRelMessage pubRel = (MqttPubRelMessage) decodeOne("62 02 00 01");
        assertEquals(MqttMessageType.PUBREL, pubRel.getMessageType());
        assertEquals(1, pubRel.getPacketId());

        input.clearAndRelease();
        output.clearAndRelease();
        MqttPubCompMessage pubComp = (MqttPubCompMessage) decodeOne("70 02 00 02");
        assertEquals(MqttMessageType.PUBCOMP, pubComp.getMessageType());
        assertEquals(2, pubComp.getPacketId());
    }

    @Test
    void pubackFamilyEncodesToTheVectors() throws Throwable {
        MqttPubAckMessage pubAck = new MqttPubAckMessage();
        pubAck.setPacketId(1);
        assertEncoded("40 02 00 01", pubAck);

        MqttPubRelMessage pubRel = new MqttPubRelMessage();
        pubRel.setPacketId(2);
        assertEncoded("62 02 00 02", pubRel);

        MqttPubRecMessage pubRec = new MqttPubRecMessage();
        pubRec.setPacketId(3);
        pubRec.setReasonCode(MqttReasonCode.UNSPECIFIED_ERROR);
        assertEncoded("50 03 00 03 80", pubRec, MqttVersion.MQTT_5);
    }

    @Test
    void pubackRejectsWrongFlagsAndTrailingBytes() throws Throwable {
        // PUBACK with flag 1 set.
        input.offerMessage(wire("41 02 00 01"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));

        input.clearAndRelease();
        output.clearAndRelease();
        // PUBACK with a trailing byte on MQTT 3.1.1.
        input.offerMessage(wire("40 03 00 01 00"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    // ---------------------------------------------------------------- SUBSCRIBE / SUBACK

    @Test
    void subscribeVector311() throws Throwable {
        MqttSubscribeMessage subscribe = (MqttSubscribeMessage) decodeOne("82 0E 00 01 00 03 61 2F 2B 00 00 03 62 2F 23 01");
        assertEquals(1, subscribe.getPacketId());
        assertEquals(2, subscribe.getSubscriptions().size());
        assertEquals("a/+", subscribe.getSubscriptions().get(0).getTopic());
        assertEquals(MqttQoS.AT_MOST_ONCE, subscribe.getSubscriptions().get(0).getQos());
        assertEquals("b/#", subscribe.getSubscriptions().get(1).getTopic());
        assertEquals(MqttQoS.AT_LEAST_ONCE, subscribe.getSubscriptions().get(1).getQos());
    }

    @Test
    void subscribeEncodesToTheVector() throws Throwable {
        MqttSubscribeMessage message = new MqttSubscribeMessage();
        message.setPacketId(1);
        MqttSubscribeMessage.Entry first = new MqttSubscribeMessage.Entry();
        first.setTopic("a/+");
        first.setOptions(0x00);
        MqttSubscribeMessage.Entry second = new MqttSubscribeMessage.Entry();
        second.setTopic("b/#");
        second.setOptions(0x01);
        message.getSubscriptions().add(first);
        message.getSubscriptions().add(second);
        assertEncoded("82 0E 00 01 00 03 61 2F 2B 00 00 03 62 2F 23 01", message);
    }

    @Test
    void subscribeRejectsQos3AndReservedOptions() throws Throwable {
        input.offerMessage(wire("82 08 00 01 00 03 61 2F 2B 03"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));

        input.clearAndRelease();
        output.clearAndRelease();
        // Reserved bits 2..7 set on MQTT 3.1.1.
        input.offerMessage(wire("82 08 00 01 00 03 61 2F 2B FC"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    @Test
    void subscribeRejectsEmptyPayload() throws Throwable {
        input.offerMessage(wire("82 02 00 01"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    @Test
    void subackVector311() throws Throwable {
        MqttSubAckMessage subAck = (MqttSubAckMessage) decodeOne("90 05 00 01 01 02 80");
        assertEquals(1, subAck.getPacketId());
        assertEquals(3, subAck.getReturnCodes().size());
        assertEquals(MqttQoS.AT_LEAST_ONCE, subAck.getGrantedQos(0));
        assertEquals(MqttQoS.EXACTLY_ONCE, subAck.getGrantedQos(1));
        assertNull(subAck.getGrantedQos(2));
    }

    @Test
    void subackEncodesToTheVector() throws Throwable {
        MqttSubAckMessage message = new MqttSubAckMessage();
        message.setPacketId(1);
        message.getReturnCodes().add(0x01);
        message.getReturnCodes().add(0x02);
        message.getReturnCodes().add(0x80);
        assertEncoded("90 05 00 01 01 02 80", message);
    }

    // ---------------------------------------------------------------- UNSUBSCRIBE / UNSUBACK

    @Test
    void unsubscribeVector311() throws Throwable {
        MqttUnsubscribeMessage unsubscribe = (MqttUnsubscribeMessage) decodeOne("A2 0C 00 01 00 03 61 2F 62 00 03 63 2F 64");
        assertEquals(1, unsubscribe.getPacketId());
        assertEquals(2, unsubscribe.getTopicFilters().size());
        assertEquals("a/b", unsubscribe.getTopicFilters().get(0));
        assertEquals("c/d", unsubscribe.getTopicFilters().get(1));
    }

    @Test
    void unsubscribeEncodesToTheVector() throws Throwable {
        MqttUnsubscribeMessage message = new MqttUnsubscribeMessage();
        message.setPacketId(1);
        message.getTopicFilters().add("a/b");
        message.getTopicFilters().add("c/d");
        assertEncoded("A2 0C 00 01 00 03 61 2F 62 00 03 63 2F 64", message);
    }

    @Test
    void unsubackVector311() throws Throwable {
        MqttUnsubAckMessage unsubAck = (MqttUnsubAckMessage) decodeOne("B0 02 00 01");
        assertEquals(1, unsubAck.getPacketId());
        assertTrue(unsubAck.getReturnCodes().isEmpty());
    }

    @Test
    void unsubackEncodesToTheVector() throws Throwable {
        MqttUnsubAckMessage message = new MqttUnsubAckMessage();
        message.setPacketId(1);
        assertEncoded("B0 02 00 01", message);
    }

    // ---------------------------------------------------------------- PING / DISCONNECT

    @Test
    void pingAndDisconnectVectors() throws Throwable {
        MqttPingMessage pingReq = (MqttPingMessage) decodeOne("C0 00");
        assertEquals(MqttMessageType.PINGREQ, pingReq.getMessageType());

        input.clearAndRelease();
        output.clearAndRelease();
        MqttPingMessage pingResp = (MqttPingMessage) decodeOne("D0 00");
        assertEquals(MqttMessageType.PINGRESP, pingResp.getMessageType());

        input.clearAndRelease();
        output.clearAndRelease();
        MqttMessage disconnect = decodeOne("E0 00");
        assertEquals(MqttMessageType.DISCONNECT, disconnect.getMessageType());
    }

    @Test
    void pingAndDisconnectEncodeToTheVectors() throws Throwable {
        assertEncoded("C0 00", new MqttPingMessage(MqttMessageType.PINGREQ));
        assertEncoded("D0 00", new MqttPingMessage(MqttMessageType.PINGRESP));
        assertEncoded("E0 00", new net.hasor.neta.codec.net.mqtt.message.MqttDisconnectMessage());
    }

    @Test
    void pingRejectsPayload() throws Throwable {
        input.offerMessage(wire("C0 01 00"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    // ---------------------------------------------------------------- framing errors

    @Test
    void rejectsReservedPacketType() throws Throwable {
        input.offerMessage(wire("F0 00"));
        MqttException e = assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
        assertEquals(MqttReasonCode.MALFORMED_PACKET, e.getReasonCode());
    }

    @Test
    void rejectsLongRemainingLength() throws Throwable {
        // Five continuation bytes: the Remaining Length itself is malformed.
        input.offerMessage(wire("10 80 80 80 80 80 01"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    @Test
    void rejectsOversizePacketBeforeItsPayloadArrives() throws Throwable {
        // Announced packet length far above the configured limit, payload not sent at all.
        MqttDecoder decoder = new MqttDecoder(64);
        input.offerMessage(wire("10 FF FF FF 7F"));
        MqttException e = assertThrows(MqttException.class, () -> decoder.onMessage(null, input, output));
        assertEquals(MqttReasonCode.PACKET_TOO_LARGE, e.getReasonCode());
    }

    @Test
    void consumesEmptyTransportInputWithoutDroppingPartialPackets() throws Throwable {
        // A plaintext QUIC stream can deliver FIN as an empty buffer after the last packet.
        ByteBuf empty = ByteBufAllocator.DEFAULT.buffer(1);
        input.offerMessage(ByteBuf.EMPTY);
        input.offerMessage(empty);
        assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
        assertTrue(empty.isFree());
        assertFalse(input.hasMore());
        assertFalse(output.hasMore());

        input.offerMessage(wire("C0"));
        input.offerMessage(ByteBuf.EMPTY);
        assertEquals(ProtoStatus.Stop, decoder.onMessage(null, input, output));
        assertFalse(output.hasMore());

        input.offerMessage(wire("00"));
        assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
        assertEquals(MqttMessageType.PINGREQ, output.peekMessage().getMessageType());
        assertFalse(input.hasMore());
    }

    @Test
    void waitsForIncompletePackets() throws Throwable {
        // The first half of a CONNECT: nothing may be emitted yet.
        input.offerMessage(wire("10 0F 00 04 4D 51 54 54 04 02 00 0A"));
        assertEquals(ProtoStatus.Stop, decoder.onMessage(null, input, output));
        assertFalse(output.hasMore());

        // The rest of the CONNECT completes the packet.
        input.offerMessage(wire("00 03 61 62 63"));
        assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
        assertInstanceOf(MqttConnectMessage.class, output.takeMessage());
        assertFalse(input.hasMore());
    }

    @Test
    void waitsForSplitMultiByteRemainingLength() throws Throwable {
        // PUBLISH with a two byte Remaining Length announcing a 128 byte payload.
        byte[] payload = new byte[123];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }

        ByteBuf frame = ByteBufAllocator.DEFAULT.buffer();
        frame.writeByte((byte) 0x30);
        frame.writeByte((byte) 0x80);
        frame.writeByte((byte) 0x01);
        frame.writeInt16((short) 3);
        frame.writeBytes("a/b".getBytes(StandardCharsets.UTF_8), 0, 3);
        frame.writeBytes(payload, 0, payload.length);
        frame.markWriter();

        ByteBuf head = frame.slice(0, 8);
        head.markWriter();
        input.offerMessage(head);
        assertEquals(ProtoStatus.Stop, decoder.onMessage(null, input, output));
        assertFalse(output.hasMore());

        ByteBuf tail = frame.slice(8, frame.readableBytes() - 8);
        tail.markWriter();
        input.offerMessage(tail);
        assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
        MqttPublishMessage publish = (MqttPublishMessage) output.peekMessage();
        assertEquals(123, publish.getPayload().readableBytes());
        assertEquals(payload[0], publish.getPayload().getByte(0));
        assertEquals(payload[122], publish.getPayload().getByte(122));
        frame.release();
    }

    @Test
    void decodesStickyPackets() throws Throwable {
        MqttDecoder decoder = new MqttDecoder();
        input.offerMessage(wire("C0 00 D0 00 E0 00"));
        assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
        assertEquals(MqttMessageType.PINGREQ, output.takeMessage().getMessageType());
        assertEquals(MqttMessageType.PINGRESP, output.takeMessage().getMessageType());
        assertEquals(MqttMessageType.DISCONNECT, output.takeMessage().getMessageType());
        assertFalse(input.hasMore());
    }

    @Test
    void packetsWithMultipleEncodingsOfStringLength() throws Throwable {
        // Topic with a two byte topic length where the high byte is zero.
        MqttPublishMessage publish = (MqttPublishMessage) decodeOne("30 07 00 03 61 2F 62 68 69");
    }

    @Test
    void dropsTheMalformedFrameAndContinues() throws Throwable {
        // A QoS 3 PUBLISH followed by a PINGREQ: the bad frame is dropped, the good one survives.
        input.offerMessage(wire("36 07 00 03 61 2F 62 68 69 C0 00"));
        MqttException e = assertThrows(MqttException.class, () -> decoder.onMessage(null, input, output));
        assertEquals(MqttReasonCode.MALFORMED_PACKET, e.getReasonCode());
        assertFalse(output.hasMore());

        // The next round sees only the frame after the dropped one.
        decoder.onMessage(null, input, output);
        assertEquals(MqttMessageType.PINGREQ, output.takeMessage().getMessageType());
        assertFalse(input.hasMore());
    }

    // ---------------------------------------------------------------- UTF-8 validation

    @Test
    void rejectsIllFormedUtf8InTopic() throws Throwable {
        // 0xC3 alone inside the topic length.
        input.offerMessage(wire("30 05 00 03 61 C3 62 69"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));

        input.clearAndRelease();
        output.clearAndRelease();
        // U+0000 inside the topic.
        input.offerMessage(wire("30 07 00 03 61 00 62 68 69"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    // ---------------------------------------------------------------- MQTT 5.0

    @Test
    void connectVector50WithProperties() throws Throwable {
        // MQTT/5, keep alive 10, property length 5: session expiry (0x11) = 60, client id "abc".
        MqttConnectMessage connect = (MqttConnectMessage) decodeOne("10 15 00 04 4D 51 54 54 05 02 00 0A 05 11 00 00 00 3C 00 03 61 62 63");
        assertEquals(MqttVersion.MQTT_5, connect.getVersion());
        assertNotNull(connect.getProperties());
        assertEquals(60, connect.getProperties().getInteger(MqttProperties.SESSION_EXPIRY_INTERVAL));
    }

    @Test
    void connectEncodesToTheVector50() throws Throwable {
        MqttConnectMessage message = new MqttConnectMessage();
        message.setVersion(MqttVersion.MQTT_5);
        message.setClientId("abc");
        message.setCleanSession(true);
        message.setKeepAlive(10);
        MqttProperties properties = new MqttProperties();
        properties.setInteger(MqttProperties.SESSION_EXPIRY_INTERVAL, 60);
        message.setProperties(properties);
        assertEncoded("10 15 00 04 4D 51 54 54 05 02 00 0A 05 11 00 00 00 3C 00 03 61 62 63", message);
    }

    @Test
    void publishVector50WithProperties() throws Throwable {
        becomeVersion50();
        // PUBLISH QoS 0, properties: payload format (0x01)=1, user property (0x26) a=b, content type (0x03) text.
        MqttPublishMessage publish = (MqttPublishMessage) decodeOne("30 18 00 03 61 2F 62"//
                + " 10 01 01 26 00 01 61 00 01 62 03 00 04 74 65 78 74"//
                + " 68 69");
        MqttProperties properties = publish.getProperties();
        assertNotNull(properties);
        assertEquals(1, properties.getInteger(MqttProperties.PAYLOAD_FORMAT_INDICATOR));
        assertEquals("text", properties.getString(MqttProperties.CONTENT_TYPE));
        assertEquals(1, properties.getUserProperties().size());
        assertArrayEquals(new String[] { "a", "b" }, properties.getUserProperties().get(0));
        assertArrayEquals(new byte[] { 'h', 'i' }, toBytes(publish.getPayload()));
    }

    @Test
    void publishEncodesToTheVector50() throws Throwable {
        MqttPublishMessage message = new MqttPublishMessage(MqttQoS.AT_MOST_ONCE);
        message.setTopic("a/b");
        MqttProperties properties = new MqttProperties();
        properties.setInteger(MqttProperties.PAYLOAD_FORMAT_INDICATOR, 1);
        properties.addUserProperty("a", "b");
        properties.setString(MqttProperties.CONTENT_TYPE, "text");
        message.setProperties(properties);
        message.setPayload(ByteBuf.wrap(new byte[] { 'h', 'i' }));
        message.getPayload().markWriter();
        assertEncoded("30 18 00 03 61 2F 62 10 01 01 03 00 04 74 65 78 74 26 00 01 61 00 01 62 68 69", message, MqttVersion.MQTT_5);
    }

    @Test
    void pubackOmissionRules50() throws Throwable {
        becomeVersion50();
        // Remaining length 2: reason code and properties omitted, reason is SUCCESS.
        MqttPubAckMessage pubAck = (MqttPubAckMessage) decodeOne("40 02 00 01");
        assertEquals(MqttReasonCode.SUCCESS, pubAck.getReasonCode());
        assertNull(pubAck.getProperties());

        input.clearAndRelease();
        output.clearAndRelease();
        // Remaining length 3: reason code only.
        pubAck = (MqttPubAckMessage) decodeOne("40 03 00 01 10");
        assertEquals(MqttReasonCode.NO_MATCHING_SUBSCRIBERS, pubAck.getReasonCode());
        assertNull(pubAck.getProperties());
    }

    @Test
    void pubackEncodesOmissionRules50() throws Throwable {
        // The encoder consumes a message, so every packet uses its own instance.
        MqttPubAckMessage minimal = new MqttPubAckMessage();
        minimal.setPacketId(1);
        assertEncoded("40 02 00 01", minimal, MqttVersion.MQTT_5);

        MqttPubAckMessage withReason = new MqttPubAckMessage();
        withReason.setPacketId(1);
        withReason.setReasonCode(MqttReasonCode.NO_MATCHING_SUBSCRIBERS);
        assertEncoded("40 03 00 01 10", withReason, MqttVersion.MQTT_5);

        MqttProperties properties = new MqttProperties();
        properties.setString(MqttProperties.REASON_STRING, "no");
        MqttPubAckMessage withProperties = new MqttPubAckMessage();
        withProperties.setPacketId(1);
        withProperties.setReasonCode(MqttReasonCode.NO_MATCHING_SUBSCRIBERS);
        withProperties.setProperties(properties);
        assertEncoded("40 09 00 01 10 05 1F 00 02 6E 6F", withProperties, MqttVersion.MQTT_5);
    }

    @Test
    void connackEncodesToTheVector50() throws Throwable {
        becomeVersion50();
        MqttConnAckMessage message = new MqttConnAckMessage();
        message.setSessionPresent(true);
        assertEncoded("20 03 01 00 00", message, MqttVersion.MQTT_5);
    }

    @Test
    void disconnectAndAuthVectors50() throws Throwable {
        becomeVersion50();
        // DISCONNECT with reason 0x00 and no properties.
        MqttMessage message = decodeOne("E0 00");
        assertEquals(MqttMessageType.DISCONNECT, message.getMessageType());

        input.clearAndRelease();
        output.clearAndRelease();
        // DISCONNECT with reason 0x04 (with will message) and property length 0.
        net.hasor.neta.codec.net.mqtt.message.MqttDisconnectMessage disconnect//
                = (net.hasor.neta.codec.net.mqtt.message.MqttDisconnectMessage) decodeOne("E0 02 04 00");
        assertEquals(MqttReasonCode.DISCONNECT_WITH_WILL_MESSAGE, disconnect.getReasonCode());
        assertNotNull(disconnect.getProperties());
        assertTrue(disconnect.getProperties().isEmpty());

        input.clearAndRelease();
        output.clearAndRelease();
        // AUTH: reason 0x18 (continue) with authentication method x.
        net.hasor.neta.codec.net.mqtt.message.MqttAuthMessage auth = (net.hasor.neta.codec.net.mqtt.message.MqttAuthMessage) decodeOne("F0 06 18 04 15 00 01 78");
        assertEquals(MqttReasonCode.CONTINUE_AUTHENTICATION, auth.getReasonCode());
    }

    @Test
    void disconnectAndAuthEncodeToTheVectors50() throws Throwable {
        assertEncoded("E0 00", new net.hasor.neta.codec.net.mqtt.message.MqttDisconnectMessage(), MqttVersion.MQTT_5);

        net.hasor.neta.codec.net.mqtt.message.MqttDisconnectMessage withWill = new net.hasor.neta.codec.net.mqtt.message.MqttDisconnectMessage();
        withWill.setReasonCode(MqttReasonCode.DISCONNECT_WITH_WILL_MESSAGE);
        assertEncoded("E0 01 04", withWill, MqttVersion.MQTT_5);

        net.hasor.neta.codec.net.mqtt.message.MqttAuthMessage auth = new net.hasor.neta.codec.net.mqtt.message.MqttAuthMessage();
        auth.setReasonCode(MqttReasonCode.CONTINUE_AUTHENTICATION);
        MqttProperties properties = new MqttProperties();
        properties.setString(MqttProperties.AUTHENTICATION_METHOD, "x");
        auth.setProperties(properties);
        assertEncoded("F0 06 18 04 15 00 01 78", auth, MqttVersion.MQTT_5);
    }

    @Test
    void authIsForbiddenBeforeVersion50() throws Throwable {
        input.offerMessage(wire("F0 06 18 04 15 00 01 78"));
        assertThrows(MqttException.class, () -> new MqttDecoder().onMessage(null, input, output));
    }

    @Test
    void unknownPropertyIsMalformed50() throws Throwable {
        becomeVersion50();
        // Property identifier 0x42 does not exist.
        input.offerMessage(wire("30 0B 00 03 61 2F 62 05 42 00 00 00 00"));
        MqttException e = assertThrows(MqttException.class, () -> decoder.onMessage(null, input, output));
        assertEquals(MqttReasonCode.MALFORMED_PACKET, e.getReasonCode());
    }

    @Test
    void subscribeVector50WithProperties() throws Throwable {
        becomeVersion50();
        // SUBSCRIBE: packet id 1, property length 0, topic "a/+" options 0x01, topic "b/#" options 0x02.
        MqttSubscribeMessage subscribe = (MqttSubscribeMessage) decodeOne("82 0F 00 01 00 00 03 61 2F 2B 01 00 03 62 2F 23 02");
        assertEquals(1, subscribe.getPacketId());
        assertNotNull(subscribe.getProperties());
        assertTrue(subscribe.getProperties().isEmpty());
        assertEquals(2, subscribe.getSubscriptions().size());
        assertEquals(0x01, subscribe.getSubscriptions().get(0).getOptions());
        assertEquals(0x02, subscribe.getSubscriptions().get(1).getOptions());
    }

    /** Establishes MQTT 5.0 as the version of the shared decoder. */
    private void becomeVersion50() throws Throwable {
        decodeOne("10 15 00 04 4D 51 54 54 05 02 00 0A 05 11 00 00 00 3C 00 03 61 62 63");
    }

    // ---------------------------------------------------------------- helpers

    private void assertEncoded(String hex, MqttMessage message) throws Throwable {
        assertEncoded(hex, message, null);
    }

    private void assertEncoded(String hex, MqttMessage message, MqttVersion contextVersion) throws Throwable {
        ProtoQueue<MqttMessage> source = new ProtoQueue<>(8);
        ProtoQueue<ByteBuf> target = new ProtoQueue<>(8);
        try {
            source.offerMessage(message);
            MqttVersion defaultVersion = contextVersion == null ? MqttVersion.MQTT_3_1_1 : contextVersion;
            ProtoStatus status = new MqttEncoder(defaultVersion).onMessage(null, source, target);
            assertEquals(ProtoStatus.Next, status);
            assertWire(hex, target.peekMessage());
        } finally {
            source.clearAndRelease();
            target.clearAndRelease();
        }
    }

    private static byte[] toBytes(ByteBuf buf) {
        byte[] bytes = new byte[buf.readableBytes()];
        buf.getBytes(buf.readerIndex(), bytes);
        return bytes;
    }
}
