/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.codec.net.mqtt.message.*;
import static org.junit.jupiter.api.Assertions.*;

/** Run the same client exchange on the loopback test server and an independent broker. */
final class MqttExchange {
    private final LinkedBlockingQueue<Object> inbox = new LinkedBlockingQueue<>();
    private final NetChannel                  channel;

    private MqttExchange(NetChannel channel) {
        this.channel = channel;
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, event -> {
            this.inbox.add(event.isSuccess() ? event.getData() : event.getError());
        });
    }

    static void exchange(NetChannel channel, MqttVersion version) throws Exception {
        MqttExchange peer = new MqttExchange(channel);
        String id = "neta" + UUID.randomUUID().toString().substring(0, 8);
        String topic = "neta/test/" + id;
        MqttConnectMessage connect = new MqttConnectMessage();
        connect.setVersion(version);
        connect.setClientId(id);
        connect.setCleanSession(true);
        peer.send(connect);
        peer.expect(MqttConnAckMessage.class, ack -> {
            assertFalse(ack.isSessionPresent());
            assertEquals(MqttReasonCode.SUCCESS, ack.getReasonCode());
        });

        // 先验证 QoS 1 / 2 的确认，再订阅，避免把回送顺序当成协议约束。
        peer.send(publish(topic, MqttQoS.AT_LEAST_ONCE, 7));
        peer.expect(MqttPubAckMessage.class, ack -> checkReply(ack, 7));
        peer.send(publish(topic, MqttQoS.EXACTLY_ONCE, 9));
        peer.expect(MqttPubRecMessage.class, ack -> checkReply(ack, 9));
        var release = new MqttPubRelMessage();
        release.setPacketId(9);
        peer.send(release);
        peer.expect(MqttPubCompMessage.class, ack -> checkReply(ack, 9));

        var subscribe = new MqttSubscribeMessage();
        subscribe.setPacketId(10);
        var entry = new MqttSubscribeMessage.Entry();
        entry.setTopic(topic);
        subscribe.getSubscriptions().add(entry);
        if (version.hasProperties()) {
            // 两字节变长整数。外部 Broker 需要正确解析整个 SUBSCRIBE 并在投递时带回。
            MqttProperties fields = new MqttProperties();
            fields.addSubscriptionIdentifier(128);
            subscribe.setProperties(fields);
        }
        peer.send(subscribe);
        peer.expect(MqttSubAckMessage.class, ack -> {
            assertEquals(10, ack.getPacketId());
            assertEquals(List.of(0), ack.getReturnCodes());
        });

        peer.send(publish(topic, MqttQoS.AT_MOST_ONCE, -1));
        peer.expect(MqttPublishMessage.class, delivery -> {
            assertEquals(topic, delivery.getTopic());
            if (version.hasProperties()) {
                assertEquals(List.of(128), delivery.getProperties().getSubscriptionIdentifiers());
            }
            ByteBuf payload = delivery.getPayload();
            assertEquals("neta 温度", payload.readString(payload.readableBytes(), StandardCharsets.UTF_8));
        });

        var unsubscribe = new MqttUnsubscribeMessage();
        unsubscribe.setPacketId(11);
        unsubscribe.getTopicFilters().add(topic);
        peer.send(unsubscribe);
        peer.expect(MqttUnsubAckMessage.class, ack -> {
            assertEquals(11, ack.getPacketId());
            assertEquals(version.hasProperties() ? List.of(0) : List.of(), ack.getReturnCodes());
        });
        peer.send(new MqttPingMessage(MqttMessageType.PINGREQ));
        peer.expect(MqttPingMessage.class, reply -> assertEquals(MqttMessageType.PINGRESP, reply.getMessageType()));
        peer.send(new MqttDisconnectMessage());
    }

    private static MqttPublishMessage publish(String topic, MqttQoS qos, int id) {
        MqttPublishMessage message = new MqttPublishMessage(qos);
        message.setTopic(topic);
        message.setPacketId(id);
        message.setPayload(ByteBuf.wrap("neta 温度".getBytes(StandardCharsets.UTF_8)));
        return message;
    }

    private static void checkReply(AbstractMqttPublishReply ack, int id) {
        assertEquals(id, ack.getPacketId());
        assertTrue(ack.getReasonCode().getCode() < 0x80, ack::toString);
    }

    private void send(MqttMessage message) throws Exception {
        this.channel.sendData(message).get(5, TimeUnit.SECONDS);
    }

    private <T extends MqttMessage> void expect(Class<T> type, Consumer<T> check) throws InterruptedException {
        Object received = this.inbox.poll(5, TimeUnit.SECONDS);
        if (received instanceof Throwable error) {
            throw new AssertionError(error);
        }
        MqttMessage message = assertInstanceOf(MqttMessage.class, received, type::getSimpleName);
        try {
            check.accept(assertInstanceOf(type, message));
        } finally {
            message.release();
        }
    }
}
