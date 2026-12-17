/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.util.Collections;
import java.util.List;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.codec.net.mqtt.message.MqttMessage;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.codec.net.mqtt.MqttTestSupport.wire;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests for the rare path where the downstream queue accepts a slot check
 * but rejects the offer (a shared queue race). The rejected frame must be delivered
 * exactly once and leave no bytes behind.
 * @author 赵永春 (zyc@hasor.net)
 */
class MqttPendingOfferTest {
    /** Rejects the first offer after the slot check, then delegates. */
    private static final class FlakyQueue extends ProtoQueue<MqttMessage> {
        private boolean rejectedOnce;

        FlakyQueue(int capacity) {
            super(capacity);
        }

        @Override
        public boolean offerMessage(MqttMessage offerMessage) {
            if (!this.rejectedOnce) {
                this.rejectedOnce = true;
                return false;
            }
            return super.offerMessage(offerMessage);
        }

        @Override
        public boolean offerMessage(List<MqttMessage> offerList) {
            if (!this.rejectedOnce) {
                this.rejectedOnce = true;
                return false;
            }
            return super.offerMessage(offerList);
        }

        @Override
        public boolean offerMessage(ProtoRcvQueue<MqttMessage> offerList) {
            if (!this.rejectedOnce) {
                this.rejectedOnce = true;
                return false;
            }
            return super.offerMessage(offerList);
        }
    }

    @Test
    void pendingOfferDeliversExactlyOnce() throws Throwable {
        ProtoQueue<ByteBuf> input = new ProtoQueue<>(8);
        FlakyQueue output = new FlakyQueue(8);
        try {
            input.offerMessage(wire("C0 00"));
            MqttDecoder decoder = new MqttDecoder();

            // The offer is rejected after the slot check; the frame bytes are consumed
            // and the message is held as pending.
            assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
            assertTrue(output.queueSize() <= 1);
            assertEquals(0, input.queueSize(), "frame bytes are consumed with the pending message");

            // Next round: the pending message is re-offered, no duplicate is decoded.
            assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
            assertEquals(1, output.queueSize(), "exactly one message despite the rejected offer");
            assertEquals(0, input.queueSize());

            // A following packet decodes normally after the pending path.
            input.offerMessage(wire("D0 00"));
            assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
            assertEquals(2, output.queueSize());
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }

    @Test
    void pendingOfferWithStillFullQueueKeepsTheMessage() throws Throwable {
        ProtoQueue<ByteBuf> input = new ProtoQueue<>(8);
        ProtoQueue<MqttMessage> output = new ProtoQueue<>(1);
        try {
            input.offerMessage(wire("C0 00"));
            MqttDecoder decoder = new MqttDecoder();

            // Fill the only slot; a decoder round must not lose the frame.
            output.offerMessage(Collections.singletonList(new net.hasor.neta.codec.net.mqtt.message.MqttPingMessage(MqttMessageType.PINGREQ)));
            assertEquals(ProtoStatus.Stop, decoder.onMessage(null, input, output));
            assertEquals(1, input.queueSize(), "frame waits until the queue has a slot");

            output.takeMessage().release();
            assertEquals(ProtoStatus.Next, decoder.onMessage(null, input, output));
            assertEquals(1, output.queueSize());
            assertEquals(0, input.queueSize());
        } finally {
            input.clearAndRelease();
            output.clearAndRelease();
        }
    }
}
