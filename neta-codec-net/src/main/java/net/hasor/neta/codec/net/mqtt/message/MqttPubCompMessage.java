/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;

/** PUBCOMP packet. Complete the QoS 2 exchange after PUBREL. */
public final class MqttPubCompMessage extends AbstractMqttPublishReply {
    public MqttPubCompMessage() {
        super(MqttMessageType.PUBCOMP);
    }
}
