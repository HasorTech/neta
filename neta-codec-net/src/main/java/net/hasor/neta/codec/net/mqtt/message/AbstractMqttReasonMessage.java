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

/** A control packet with a single reason code and optional MQTT 5 properties. */
public abstract class AbstractMqttReasonMessage extends AbstractMqttMessage {
    private MqttReasonCode reasonCode;
    private MqttProperties properties;

    protected AbstractMqttReasonMessage(MqttMessageType type) {
        super(type);
        this.reasonCode = type == MqttMessageType.DISCONNECT ? MqttReasonCode.NORMAL_DISCONNECTION : MqttReasonCode.SUCCESS;
    }

    public MqttReasonCode getReasonCode() {
        return this.reasonCode;
    }

    public void setReasonCode(MqttReasonCode reasonCode) {
        this.reasonCode = reasonCode;
    }

    @Override
    public MqttProperties getProperties() {
        return this.properties;
    }

    public void setProperties(MqttProperties properties) {
        this.properties = properties;
    }

    @Override
    public String toString() {
        return getMessageType() + "{reasonCode=" + this.reasonCode + "}";
    }
}
