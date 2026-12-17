/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.util.*;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.net.mqtt.message.*;

/**
 * A minimal in-pipeline MQTT broker used as the peer of the client interop tests.
 * <p>
 * Received control packets are answered through {@link ProtoContext#sendData(Object)}:
 * CONNACK for CONNECT, SUBACK (granting the lower of the requested QoS and QoS 1) for
 * SUBSCRIBE, PUBACK for QoS 1 and PUBREC/PUBCOMP for QoS 2 publishes, PINGRESP for
 * PINGREQ. Each subscribed payload is echoed back to the client as a QoS 0 message.
 * <p>
 * One instance serves one connection, the QoS 2 packet identifiers in flight are
 * tracked per instance.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MiniBroker implements ProtoDuplex<MqttMessage, Object, MqttMessage, MqttMessage> {
    private final Map<String, Integer> subscriptions   = new HashMap<>();
    private final Set<Integer>         awaitingRelease = new HashSet<>();

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,//
            ProtoRcvQueue<MqttMessage> rcvUp, ProtoSndQueue<Object> rcvDown,//
            ProtoRcvQueue<MqttMessage> sndUp, ProtoSndQueue<MqttMessage> sndDown) throws Throwable {
        if (isRcv) {
            while (rcvUp.hasMore()) {
                MqttMessage message = rcvUp.takeMessage();
                try {
                    for (MqttMessage reply : brokerReply(message)) {
                        context.sendData(reply);
                    }
                } finally {
                    message.release();
                }
            }
            return ProtoStatus.Next;
        }

        // Outbound pass-through: application messages flow on to the encoder.
        while (sndUp.hasMore() && sndDown.hasSlot()) {
            sndDown.offerMessage(sndUp.takeMessage(Math.min(sndUp.queueSize(), sndDown.slotSize())));
        }
        return ProtoStatus.Next;
    }

    private List<MqttMessage> brokerReply(MqttMessage message) {
        List<MqttMessage> replies = new ArrayList<>();
        if (message instanceof MqttConnectMessage) {
            replies.add(new MqttConnAckMessage());
        } else if (message instanceof MqttSubscribeMessage subscribe) {
            MqttSubAckMessage subAck = new MqttSubAckMessage();
            subAck.setPacketId(subscribe.getPacketId());
            for (MqttSubscribeMessage.Entry entry : subscribe.getSubscriptions()) {
                MqttProperties fields = subscribe.getProperties();
                Integer id = fields == null ? null : fields.getInteger(MqttProperties.SUBSCRIPTION_IDENTIFIER);
                this.subscriptions.put(entry.getTopic(), id);
                subAck.getReturnCodes().add(Math.min(entry.getQos().getCode(), 1));
            }
            replies.add(subAck);
        } else if (message instanceof MqttUnsubscribeMessage unsubscribe) {
            var ack = new MqttUnsubAckMessage();
            ack.setPacketId(unsubscribe.getPacketId());
            for (String filter : unsubscribe.getTopicFilters()) {
                boolean removed = this.subscriptions.containsKey(filter);
                this.subscriptions.remove(filter);
                if (unsubscribe.getProperties() != null) {
                    ack.getReturnCodes().add(removed ? 0 : 0x11);
                }
            }
            replies.add(ack);
        } else if (message instanceof MqttPublishMessage publish) {
            if (publish.getQos() == MqttQoS.AT_LEAST_ONCE) {
                MqttPubAckMessage pubAck = new MqttPubAckMessage();
                pubAck.setPacketId(publish.getPacketId());
                replies.add(pubAck);
            } else if (publish.getQos() == MqttQoS.EXACTLY_ONCE) {
                MqttPubRecMessage pubRec = new MqttPubRecMessage();
                pubRec.setPacketId(publish.getPacketId());
                replies.add(pubRec);
                this.awaitingRelease.add(publish.getPacketId());
            }
            if (this.subscriptions.containsKey(publish.getTopic())) {
                MqttPublishMessage echo = new MqttPublishMessage();
                echo.setTopic(publish.getTopic());
                echo.setPayload(publish.getPayload().copy());
                Integer id = this.subscriptions.get(publish.getTopic());
                if (id != null) {
                    var fields = new MqttProperties();
                    fields.addSubscriptionIdentifier(id);
                    echo.setProperties(fields);
                }
                replies.add(echo);
            }
        } else if (message instanceof MqttPubRelMessage pubRel) {
            if (this.awaitingRelease.remove(pubRel.getPacketId())) {
                MqttPubCompMessage pubComp = new MqttPubCompMessage();
                pubComp.setPacketId(pubRel.getPacketId());
                replies.add(pubComp);
            }
        } else if (message instanceof MqttPingMessage) {
            replies.add(new MqttPingMessage(MqttMessageType.PINGRESP));
        }
        return replies;
    }
}
