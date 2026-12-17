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

/**
 * UNSUBSCRIBE packet: a client removes one or more subscriptions.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttUnsubscribeMessage extends AbstractMqttMessage {
    private       int            packetId     = -1;
    private       MqttProperties properties;
    private final List<String>   topicFilters = new ArrayList<>();

    /** Creates an empty UNSUBSCRIBE packet. */
    public MqttUnsubscribeMessage() {
        super(net.hasor.neta.codec.net.mqtt.MqttMessageType.UNSUBSCRIBE);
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
     * Returns the topic filters to unsubscribe from.
     * @return the topic filters, in wire order
     */
    public List<String> getTopicFilters() {
        return topicFilters;
    }

    @Override
    public String toString() {
        return "MqttUnsubscribeMessage{packetId=" + packetId + ", topicFilters=" + topicFilters + "}";
    }
}
