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
 * SUBACK packet: a server acknowledges a SUBSCRIBE packet.
 * <p>
 * The return codes mirror the subscriptions of the SUBSCRIBE packet in order. MQTT 3.1
 * and 3.1.1 carry the values {@code 0x00} to {@code 0x02} (granted QoS) and {@code 0x80}
 * (failure). MQTT 5.0 carries reason codes, and the values {@code 0x00} to {@code 0x02}
 * again mean a granted QoS level. The codes are kept as their raw values, the helper
 * {@link #getGrantedQos(int)} resolves a granted QoS level.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttSubAckMessage extends AbstractMqttMessage {
    private       int            packetId    = -1;
    private       MqttProperties properties;
    private final List<Integer>  returnCodes = new ArrayList<>();

    /** Creates an empty SUBACK packet. */
    public MqttSubAckMessage() {
        super(MqttMessageType.SUBACK);
    }

    /**
     * Returns the Packet Identifier of the acknowledged SUBSCRIBE packet.
     * @return the Packet Identifier
     */
    public int getPacketId() {
        return packetId;
    }

    /**
     * Sets the Packet Identifier of the acknowledged SUBSCRIBE packet.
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
     * Returns the return code of each subscription, in wire order.
     * @return the return codes
     */
    public List<Integer> getReturnCodes() {
        return returnCodes;
    }

    /**
     * Returns the QoS level granted to a subscription.
     * @param index index of the subscription in the return code list
     * @return the granted QoS level, or {@code null} when the subscription failed
     */
    public MqttQoS getGrantedQos(int index) {
        int code = returnCodes.get(index);
        return code >= 0x80 ? null : MqttQoS.of(code);
    }

    @Override
    public String toString() {
        return "MqttSubAckMessage{packetId=" + packetId + ", returnCodes=" + returnCodes + "}";
    }
}
