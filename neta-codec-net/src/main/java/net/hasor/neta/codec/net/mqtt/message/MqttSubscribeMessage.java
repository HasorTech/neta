/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;
import net.hasor.neta.codec.net.mqtt.MqttQoS;

/**
 * SUBSCRIBE packet: a client subscribes to one or more topic filters.
 * <p>
 * Each subscription carries a topic filter and its options. On the wire the options
 * are one byte: bits 1-0 hold the QoS level, bit 2 the No Local flag, bits 5-4 the
 * Retain Handling and bit 3 the Retain As Published flag. MQTT 3.1 and 3.1.1 carry
 * only the QoS level.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttSubscribeMessage extends AbstractMqttMessage {
    private       int            packetId      = -1;
    private       MqttProperties properties;
    private final List<Entry>    subscriptions = new ArrayList<>();

    /** Creates an empty SUBSCRIBE packet. */
    public MqttSubscribeMessage() {
        super(MqttMessageType.SUBSCRIBE);
    }

    /**
     * Returns the Packet Identifier of the packet.
     * @return the Packet Identifier
     */
    public int getPacketId() {
        return packetId;
    }

    /**
     * Sets the Packet Identifier of the packet.
     * @param packetId the Packet Identifier
     */
    public void setPacketId(int packetId) {
        this.packetId = packetId;
    }

    /**
     * Returns the properties of the packet, MQTT 5.0 only.
     * @return the properties, or {@code null} when there are none
     */
    public MqttProperties getProperties() {
        return properties;
    }

    /**
     * Sets the properties of the packet, MQTT 5.0 only.
     * @param properties the properties, or {@code null} for none
     */
    public void setProperties(MqttProperties properties) {
        this.properties = properties;
    }

    /**
     * Returns the subscriptions of the packet.
     * @return the subscriptions, in wire order
     */
    public List<Entry> getSubscriptions() {
        return subscriptions;
    }

    @Override
    public String toString() {
        return "MqttSubscribeMessage{packetId=" + packetId + ", subscriptions=" + subscriptions + "}";
    }

    /** One subscription of a SUBSCRIBE packet. */
    public static final class Entry {
        private String topic;
        private int    options;

        /**
         * Returns the topic filter of the subscription.
         * @return the topic filter
         */
        public String getTopic() {
            return topic;
        }

        /**
         * Sets the topic filter of the subscription.
         * @param topic the topic filter
         */
        public void setTopic(String topic) {
            this.topic = topic;
        }

        /**
         * Returns the raw options byte of the subscription.
         * @return the options byte
         */
        public int getOptions() {
            return options;
        }

        /**
         * Sets the raw options byte of the subscription.
         * @param options the options byte
         */
        public void setOptions(int options) {
            this.options = options;
        }

        /**
         * Returns the QoS level of the subscription.
         * @return the QoS level
         */
        public MqttQoS getQos() {
            return MqttQoS.of(options & 0x03);
        }

        /**
         * Sets the QoS level of the subscription, keeping the other option bits.
         * @param qos the QoS level
         */
        public void setQos(MqttQoS qos) {
            this.options = (this.options & ~0x03) | qos.getCode();
        }

        public boolean isNoLocal() {
            return (this.options & 0x04) != 0;
        }

        public void setNoLocal(boolean noLocal) {
            this.options = noLocal ? this.options | 0x04 : this.options & ~0x04;
        }

        public boolean isRetainAsPublished() {
            return (this.options & 0x08) != 0;
        }

        public void setRetainAsPublished(boolean retain) {
            this.options = retain ? this.options | 0x08 : this.options & ~0x08;
        }

        /** 0 always send retained messages, 1 only for a new subscription, 2 never. */
        public int getRetainHandling() {
            return (this.options >>> 4) & 3;
        }

        public void setRetainHandling(int handling) {
            if (handling < 0 || handling > 2) {
                throw new IllegalArgumentException("retain handling must be 0, 1 or 2");
            }
            this.options = (this.options & ~0x30) | (handling << 4);
        }

        @Override
        public String toString() {
            return "Entry{topic=" + topic + ", options=0x" + Integer.toHexString(options) + "}";
        }
    }
}
