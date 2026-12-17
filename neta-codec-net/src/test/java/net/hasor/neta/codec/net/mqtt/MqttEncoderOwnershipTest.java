/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.net.mqtt.message.MqttMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.codec.net.mqtt.MqttTestSupport.wire;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The encoder owns a message from the moment it takes it out of the send queue: the
 * message, and with it the payload buffer of a PUBLISH, is released once the packet is
 * written. A message that still waits for a slot downstream is left alone.
 * @author 赵永春 (zyc@hasor.net)
 */
class MqttEncoderOwnershipTest {
    private static MqttPublishMessage publishWith(ByteBuf payload) {
        MqttPublishMessage publish = new MqttPublishMessage(MqttQoS.AT_LEAST_ONCE);
        publish.setTopic("own");
        publish.setPacketId(3);
        publish.setPayload(payload);
        return publish;
    }

    @Test
    void messageIsReleasedAfterItsPacketWasWritten() throws Throwable {
        ProtoQueue<MqttMessage> input = new ProtoQueue<>(4);
        ProtoQueue<ByteBuf> output = new ProtoQueue<>(4);
        try {
            ByteBuf payload = ByteBufAllocator.DEFAULT.buffer(8, 8);
            byte[] bytes = "hello".getBytes();
            payload.writeBytes(bytes, 0, bytes.length);
            payload.markWriter();
            assertEquals(1, payload.refCnt());
            input.offerMessage(publishWith(payload));

            assertEquals(ProtoStatus.Next, new MqttEncoder().onMessage(null, input, output));

            assertEquals(1, output.queueSize());
            assertFalse(input.hasMore(), "the message left the send queue");
            assertEquals(0, payload.refCnt(), "the message released its payload with it");
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }

    @Test
    void messageThatWaitsForASlotIsNotReleased() throws Throwable {
        ProtoQueue<MqttMessage> input = new ProtoQueue<>(4);
        ProtoQueue<ByteBuf> output = new ProtoQueue<>(1);
        try {
            ByteBuf payload = ByteBufAllocator.DEFAULT.buffer(8, 8);
            byte[] bytes = "hello".getBytes();
            payload.writeBytes(bytes, 0, bytes.length);
            payload.markWriter();
            input.offerMessage(publishWith(payload));
            // The only slot downstream is taken, so the message cannot be encoded yet.
            output.offerMessage(wire("C0 00"));
            MqttEncoder encoder = new MqttEncoder();

            assertEquals(ProtoStatus.Stop, encoder.onMessage(null, input, output));
            assertTrue(input.hasMore(), "the message stays in the send queue");
            assertEquals(1, payload.refCnt(), "a message that was not encoded is not released");

            output.takeMessage().release();
            assertEquals(ProtoStatus.Next, encoder.onMessage(null, input, output));
            assertEquals(0, payload.refCnt());
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }
}
