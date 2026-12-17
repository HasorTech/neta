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

/**
 * UNSUBACK packet: a server acknowledges an UNSUBSCRIBE packet.
 * <p>
 * MQTT 3.1 and 3.1.1 carry no reasons, the list stays empty. MQTT 5.0 carries one reason
 * code per topic filter, kept as its raw value.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttUnsubAckMessage extends AbstractMqttMessage {
    private       int            packetId    = -1;
    private       MqttProperties properties;
    private final List<Integer>  returnCodes = new ArrayList<>();

    /** Creates an empty UNSUBACK packet. */
    public MqttUnsubAckMessage() {
        super(MqttMessageType.UNSUBACK);
    }

    /**
     * Returns the Packet Identifier of the acknowledged UNSUBSCRIBE packet.
     * @return the Packet Identifier
     */
    public int getPacketId() {
        return packetId;
    }

    /**
     * Sets the Packet Identifier of the acknowledged UNSUBSCRIBE packet.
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
     * Returns the reason code of each topic filter, in wire order. Empty when the
     * packet does not carry reasons.
     * @return the return codes
     */
    public List<Integer> getReturnCodes() {
        return returnCodes;
    }

    @Override
    public String toString() {
        return "MqttUnsubAckMessage{packetId=" + packetId + ", returnCodes=" + returnCodes + "}";
    }
}
