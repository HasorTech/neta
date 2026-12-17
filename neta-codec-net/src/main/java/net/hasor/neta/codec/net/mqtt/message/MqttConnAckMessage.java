/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;
import net.hasor.neta.codec.net.mqtt.MqttReasonCode;

/**
 * CONNACK packet: a server acknowledges a connection request.
 * <p>
 * The return code depends on the version: MQTT 3.1 and 3.1.1 use the connect return
 * codes {@code 0x00} to {@code 0x05}, MQTT 5.0 uses the connect reason codes. The
 * codec keeps the reason in a {@link MqttReasonCode}.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttConnAckMessage extends AbstractMqttReasonMessage {
    private boolean sessionPresent;

    /** Creates an empty CONNACK packet. */
    public MqttConnAckMessage() {
        super(MqttMessageType.CONNACK);
    }

    /**
     * Returns whether the server kept the session state of a previous connection.
     * @return whether the Session Present flag is set
     */
    public boolean isSessionPresent() {
        return sessionPresent;
    }

    /**
     * Sets whether the server kept the session state of a previous connection.
     * @param sessionPresent whether the Session Present flag is set
     */
    public void setSessionPresent(boolean sessionPresent) {
        this.sessionPresent = sessionPresent;
    }

    @Override
    public String toString() {
        return "MqttConnAckMessage{sessionPresent=" + this.sessionPresent + ", reasonCode=" + getReasonCode() + "}";
    }
}
