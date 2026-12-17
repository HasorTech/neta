/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.io.IOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.channel.transport.virtual.VrtTransfer;
import net.hasor.neta.codec.net.mqtt.message.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.codec.net.mqtt.MqttTestSupport.wire;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Runs the codec through an in-memory pipeline: two {@link VrtChannel} instances
 * connected by a {@link VrtTransfer}.
 * @author 赵永春 (zyc@hasor.net)
 */
public class MqttPipelineTest {
    private final NetManager neta = new NetManager();

    @AfterEach
    public void shutdown() throws IOException {
        this.neta.shutdown();
    }

    @Test
    public void testDuplexLoopback311() throws Throwable {
        BlockingQueue<MqttMessage> serverReceived = new ArrayBlockingQueue<>(16);
        BlockingQueue<MqttMessage> clientReceived = new ArrayBlockingQueue<>(16);

        VrtChannel server = (VrtChannel) this.neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLast(new MqttDuplex());
        }, VrtSoConfig.asServer());
        server.subscribe(SubscribeMode.SYNC, d -> {
            if (d.getData() instanceof MqttMessage message) {
                serverReceived.offer(message);
            }
        });

        VrtChannel client = (VrtChannel) this.neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            ctx.addLast(new MqttDuplex());
        }, VrtSoConfig.asClient());
        client.subscribe(SubscribeMode.SYNC, d -> {
            if (d.getData() instanceof MqttMessage message) {
                clientReceived.offer(message);
            }
        });

        VrtTransfer transfer = new VrtTransfer(this.neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        transfer.linkTo(server, client, VrtTransfer.duplicate());

        // Client CONNECT, server CONNACK.
        MqttConnectMessage connect = new MqttConnectMessage();
        connect.setClientId("pipe");
        connect.setCleanSession(true);
        connect.setKeepAlive(30);
        client.sendData(connect).get();

        MqttMessage received = serverReceived.poll(2, TimeUnit.SECONDS);
        assertInstanceOf(MqttConnectMessage.class, received);
        assertEquals("pipe", ((MqttConnectMessage) received).getClientId());

        MqttConnAckMessage connAck = new MqttConnAckMessage();
        server.sendData(connAck).get();
        MqttMessage acked = clientReceived.poll(2, TimeUnit.SECONDS);
        assertInstanceOf(MqttConnAckMessage.class, acked);
        assertFalse(((MqttConnAckMessage) acked).isSessionPresent());

        // QoS 1 publish from the client, echoed back by the server with the same packet id.
        MqttPublishMessage publish = new MqttPublishMessage(MqttQoS.AT_LEAST_ONCE);
        publish.setTopic("loop");
        publish.setPacketId(7);
        publish.setPayload(ByteBuf.wrap(new byte[] { 1, 2, 3 }));
        publish.getPayload().markWriter();
        client.sendData(publish).get();

        MqttMessage echoed = serverReceived.poll(2, TimeUnit.SECONDS);
        assertInstanceOf(MqttPublishMessage.class, echoed);
        assertEquals("loop", ((MqttPublishMessage) echoed).getTopic());
        assertEquals(7, ((MqttPublishMessage) echoed).getPacketId());
        assertEquals(3, ((MqttPublishMessage) echoed).getPayload().readableBytes());
        echoed.release();
    }

    @Test
    public void testMqtt5ClientDecodesTheServersPackets() throws Throwable {
        BlockingQueue<MqttMessage> serverReceived = new ArrayBlockingQueue<>(16);
        BlockingQueue<MqttMessage> clientReceived = new ArrayBlockingQueue<>(16);

        // The client speaks MQTT 5.0, the server keeps the default version and learns 5.0
        // from the CONNECT.
        VrtChannel server = (VrtChannel) this.neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLast(new MqttDuplex());
        }, VrtSoConfig.asServer());
        server.subscribe(SubscribeMode.SYNC, d -> {
            if (d.getData() instanceof MqttMessage message) {
                serverReceived.offer(message);
            }
        });

        VrtChannel client = (VrtChannel) this.neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
            ctx.addLast(new MqttDuplex(MqttVersion.MQTT_5));
        }, VrtSoConfig.asClient());
        client.subscribe(SubscribeMode.SYNC, d -> {
            if (d.getData() instanceof MqttMessage message) {
                clientReceived.offer(message);
            }
        });

        VrtTransfer transfer = new VrtTransfer(this.neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());
        transfer.linkTo(server, client, VrtTransfer.duplicate());

        MqttConnectMessage connect = new MqttConnectMessage();
        connect.setVersion(MqttVersion.MQTT_5);
        connect.setClientId("pipe5");
        connect.setCleanSession(true);
        connect.setKeepAlive(30);
        client.sendData(connect).get();

        MqttMessage received = serverReceived.poll(2, TimeUnit.SECONDS);
        assertInstanceOf(MqttConnectMessage.class, received);
        assertEquals(MqttVersion.MQTT_5, ((MqttConnectMessage) received).getVersion());
        received.release();

        // The client never sees a CONNECT. The CONNACK carries a property length that
        // only parses as 5.0, and the PUBLISH carries 5.0 properties.
        server.sendData(new MqttConnAckMessage()).get();

        MqttPublishMessage serverPublish = new MqttPublishMessage(MqttQoS.AT_MOST_ONCE);
        serverPublish.setTopic("loop/5");
        serverPublish.setPayload(ByteBuf.wrap(new byte[] { 9, 8 }));
        serverPublish.getPayload().markWriter();
        MqttProperties properties = new MqttProperties();
        properties.addUserProperty("k", "v");
        serverPublish.setProperties(properties);
        server.sendData(serverPublish).get();

        MqttMessage acked = clientReceived.poll(2, TimeUnit.SECONDS);
        assertInstanceOf(MqttConnAckMessage.class, acked);
        assertEquals(MqttReasonCode.SUCCESS, ((MqttConnAckMessage) acked).getReasonCode());

        MqttMessage published = clientReceived.poll(2, TimeUnit.SECONDS);
        assertInstanceOf(MqttPublishMessage.class, published);
        assertEquals("loop/5", ((MqttPublishMessage) published).getTopic());
        assertEquals(1, published.getProperties().getUserProperties().size());
        assertEquals("v", published.getProperties().getUserProperties().get(0)[1]);
        assertEquals(2, ((MqttPublishMessage) published).getPayload().readableBytes());
        published.release();
    }

    @Test
    public void testStickyAndSplitPublishOverThePipeline() throws Throwable {
        BlockingQueue<MqttMessage> serverReceived = new ArrayBlockingQueue<>(16);
        VrtChannel server = (VrtChannel) this.neta.connectSync(new VrtSocketAddress(1), (ctx) -> {
            ctx.addLastDecoder(new MqttDecoder());
        }, VrtSoConfig.asServer());
        server.subscribe(SubscribeMode.SYNC, d -> {
            if (d.getData() instanceof MqttMessage message) {
                serverReceived.offer(message);
            }
        });

        VrtChannel client = (VrtChannel) this.neta.connectSync(new VrtSocketAddress(2), (ctx) -> {
        }, VrtSoConfig.asClient());

        VrtTransfer transfer = new VrtTransfer(this.neta);
        transfer.linkTo(client, server, VrtTransfer.duplicate());

        // Three packets glued into one buffer.
        ByteBuf sticky = wire("30 07 00 03 61 2F 62 6F 6E C0 00 E0 00");
        client.sendData(sticky).get();

        MqttMessage first = serverReceived.poll(2, TimeUnit.SECONDS);
        assertInstanceOf(MqttPublishMessage.class, first);
        assertEquals("a/b", ((MqttPublishMessage) first).getTopic());
        assertEquals(2, ((MqttPublishMessage) first).getPayload().readableBytes());
        first.release();
        assertEquals(MqttMessageType.PINGREQ, serverReceived.poll(2, TimeUnit.SECONDS).getMessageType());
        assertEquals(MqttMessageType.DISCONNECT, serverReceived.poll(2, TimeUnit.SECONDS).getMessageType());

        // One packet split into two sends.
        ByteBuf head = wire("30 07 00 03 62");
        ByteBuf tail = wire("2F 63 6F 66");
        client.sendData(head).get();
        assertNull(serverReceived.poll(300, TimeUnit.MILLISECONDS));
        client.sendData(tail).get();
        MqttMessage joined = serverReceived.poll(2, TimeUnit.SECONDS);
        assertInstanceOf(MqttPublishMessage.class, joined);
        assertEquals("b/c", ((MqttPublishMessage) joined).getTopic());
        joined.release();
    }

    @Test
    public void testDownstreamBackpressureKeepsThePacketPending() throws Throwable {
        // Direct handler level: the downstream queue has one slot, the second packet stays in the input queue.
        ProtoQueue<ByteBuf> input = new ProtoQueue<>(8);
        ProtoQueue<MqttMessage> output = new ProtoQueue<>(1);
        try {
            MqttDecoder decoder = new MqttDecoder();
            input.offerMessage(wire("C0 00"));
            input.offerMessage(wire("D0 00"));

            assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
            assertEquals(1, output.queueSize());
            assertEquals(1, input.queueSize()); // PINGREQ consumed, PINGRESP still buffered

            // Free the slot: the decoder can now consume PINGRESP.
            assertEquals(MqttMessageType.PINGREQ, output.takeMessage().getMessageType());
            assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
            assertEquals(MqttMessageType.PINGRESP, output.takeMessage().getMessageType());
            assertFalse(input.hasMore());
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }

    @Test
    public void testPublishPayloadOwnership() throws Throwable {
        // Decoder level: the PUBLISH payload is a zero-copy slice owned by the message.
        ProtoQueue<ByteBuf> input = new ProtoQueue<>(8);
        ProtoQueue<MqttMessage> output = new ProtoQueue<>(1);
        try {
            ByteBuf source = wire("32 09 00 03 61 2F 62 00 07 68 69");
            input.offerMessage(source);
            MqttDecoder decoder = new MqttDecoder();
            assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));

            MqttMessage message = output.peekMessage();
            ByteBuf payload = ((MqttPublishMessage) message).getPayload();
            assertEquals(2, payload.readableBytes());
            assertEquals(1, payload.refCnt());

            // The queue drops the message and releases its payload with it.
            output.clearAndRelease();
            assertEquals(0, payload.refCnt());
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }
}
