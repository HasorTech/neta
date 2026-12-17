/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;

/** PUBREL packet. Release a QoS 2 publication after PUBREC. */
public final class MqttPubRelMessage extends AbstractMqttPublishReply {
    public MqttPubRelMessage() {
        super(MqttMessageType.PUBREL);
    }
}
