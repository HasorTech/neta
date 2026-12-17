/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.mqtt.MqttConnectReturnCode;
import io.netty.handler.codec.mqtt.MqttMessageBuilders;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.net.mqtt.message.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Cross-checks the wire format against the Netty {@code netty-codec-mqtt} codec
 * (MQTT 3.1.1): Netty encodes, this codec decodes and vice versa.
 * @author 赵永春 (zyc@hasor.net)
 */
public class MqttNettyInteropTest {
    @Test
    public void connectEncodedByNettyDecodesHere() throws Throwable {
        io.netty.handler.codec.mqtt.MqttConnectMessage nettyConnect = MqttMessageBuilders.connect()//
                .clientId("abc").keepAlive(10).cleanSession(true).build();
        MqttMessage message = feedOurDecoder(nettyEncode(nettyConnect));

        assertInstanceOf(MqttConnectMessage.class, message);
        MqttConnectMessage connect = (MqttConnectMessage) message;
        assertEquals(MqttVersion.MQTT_3_1_1, connect.getVersion());
        assertEquals("abc", connect.getClientId());
        assertEquals(10, connect.getKeepAlive());
        assertTrue(connect.isCleanSession());
    }

    @Test
    public void publishEncodedHereDecodesByNetty() throws Throwable {
        MqttPublishMessage publish = new MqttPublishMessage(MqttQoS.AT_LEAST_ONCE);
        publish.setTopic("a/b");
        publish.setPacketId(5);
        publish.setPayload(ByteBuf.wrap(new byte[] { 'h', 'i' }));
        publish.getPayload().markWriter();

        io.netty.handler.codec.mqtt.MqttMessage nettyMessage = nettyDecode(ourEncode(publish));
        assertInstanceOf(io.netty.handler.codec.mqtt.MqttPublishMessage.class, nettyMessage);
        io.netty.handler.codec.mqtt.MqttPublishMessage nettyPublish = (io.netty.handler.codec.mqtt.MqttPublishMessage) nettyMessage;
        assertEquals("a/b", nettyPublish.variableHeader().topicName());
        assertEquals(io.netty.handler.codec.mqtt.MqttQoS.AT_LEAST_ONCE, nettyPublish.fixedHeader().qosLevel());
        assertEquals(5, nettyPublish.variableHeader().packetId());
        assertEquals(2, nettyPublish.payload().readableBytes());
        assertEquals('h', nettyPublish.payload().readByte());
        nettyPublish.release();
    }

    @Test
    public void publishEncodedByNettyDecodesHere() throws Throwable {
        io.netty.handler.codec.mqtt.MqttPublishMessage nettyPublish = MqttMessageBuilders.publish()//
                .topicName("a/b").qos(io.netty.handler.codec.mqtt.MqttQoS.AT_MOST_ONCE).retained(true)//
                .payload(Unpooled.wrappedBuffer(new byte[] { 'o', 'n' })).build();
        MqttMessage message = feedOurDecoder(nettyEncode(nettyPublish));

        assertInstanceOf(MqttPublishMessage.class, message);
        MqttPublishMessage publish = (MqttPublishMessage) message;
        assertEquals("a/b", publish.getTopic());
        assertTrue(publish.isRetain());
        assertEquals(2, publish.getPayload().readableBytes());
        publish.release();
    }

    @Test
    public void subscribeEncodedHereDecodesByNetty() throws Throwable {
        MqttSubscribeMessage subscribe = new MqttSubscribeMessage();
        subscribe.setPacketId(3);
        subscribe.getSubscriptions().add(entry("a/+", 0x01));
        subscribe.getSubscriptions().add(entry("b/#", 0x02));

        io.netty.handler.codec.mqtt.MqttMessage nettyMessage = nettyDecode(ourEncode(subscribe));
        assertInstanceOf(io.netty.handler.codec.mqtt.MqttSubscribeMessage.class, nettyMessage);
        io.netty.handler.codec.mqtt.MqttSubscribeMessage nettySubscribe = (io.netty.handler.codec.mqtt.MqttSubscribeMessage) nettyMessage;
        assertEquals(3, nettySubscribe.variableHeader().messageId());
        assertEquals(2, nettySubscribe.payload().topicSubscriptions().size());
        assertEquals("a/+", nettySubscribe.payload().topicSubscriptions().get(0).topicName());
        assertEquals(io.netty.handler.codec.mqtt.MqttQoS.AT_LEAST_ONCE, nettySubscribe.payload().topicSubscriptions().get(0).qualityOfService());
        assertEquals("b/#", nettySubscribe.payload().topicSubscriptions().get(1).topicName());
        assertEquals(io.netty.handler.codec.mqtt.MqttQoS.EXACTLY_ONCE, nettySubscribe.payload().topicSubscriptions().get(1).qualityOfService());
    }

    @Test
    public void connackEncodedByNettyDecodesHere() throws Throwable {
        io.netty.handler.codec.mqtt.MqttMessage nettyConnAck = MqttMessageBuilders.connAck()//
                .returnCode(MqttConnectReturnCode.CONNECTION_ACCEPTED).sessionPresent(true).build();
        MqttMessage message = feedOurDecoder(nettyEncode(nettyConnAck));

        assertInstanceOf(MqttConnAckMessage.class, message);
        MqttConnAckMessage connAck = (MqttConnAckMessage) message;
        assertTrue(connAck.isSessionPresent());
        assertEquals(MqttReasonCode.SUCCESS, connAck.getReasonCode());
    }

    // ---------------------------------------------------------------- helpers

    private static MqttSubscribeMessage.Entry entry(String topic, int options) {
        MqttSubscribeMessage.Entry entry = new MqttSubscribeMessage.Entry();
        entry.setTopic(topic);
        entry.setOptions(options);
        return entry;
    }

    private static byte[] nettyEncode(io.netty.handler.codec.mqtt.MqttMessage message) {
        EmbeddedChannel channel = new EmbeddedChannel(io.netty.handler.codec.mqtt.MqttEncoder.INSTANCE);
        try {
            assertTrue(channel.writeOutbound(message));
            io.netty.buffer.ByteBuf buffer = channel.readOutbound();
            byte[] bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            buffer.release();
            return bytes;
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static io.netty.handler.codec.mqtt.MqttMessage nettyDecode(net.hasor.neta.bytebuf.ByteBuf wire) {
        byte[] bytes = new byte[wire.readableBytes()];
        try {
            wire.getBytes(wire.readerIndex(), bytes);
        } finally {
            wire.release();
        }
        EmbeddedChannel channel = new EmbeddedChannel(new io.netty.handler.codec.mqtt.MqttDecoder());
        try {
            assertTrue(channel.writeInbound(Unpooled.wrappedBuffer(bytes)));
            return channel.readInbound();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static MqttMessage feedOurDecoder(byte[] wire) throws Throwable {
        ProtoQueue<ByteBuf> input = new ProtoQueue<>(8);
        ProtoQueue<MqttMessage> output = new ProtoQueue<>(8);
        try {
            input.offerMessage(ByteBuf.wrap(wire));
            assertEquals(ProtoStatus.Next, new MqttDecoder().onMessage(null, input, output));
            return output.takeMessage();
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }

    private static ByteBuf ourEncode(MqttMessage message) throws Throwable {
        ProtoQueue<MqttMessage> source = new ProtoQueue<>(8);
        ProtoQueue<ByteBuf> target = new ProtoQueue<>(8);
        try {
            source.offerMessage(message);
            assertEquals(ProtoStatus.Next, new net.hasor.neta.codec.net.mqtt.MqttEncoder().onMessage(null, source, target));
            return target.takeMessage();
        } finally {
            source.clearAndRelease();
            target.clearAndRelease();
        }
    }
}
