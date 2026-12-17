/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;

/**
 * PINGREQ and PINGRESP packets: the keep-alive exchange.
 * <p>
 * Both packets have an empty variable header and payload; one class covers the two.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttPingMessage extends AbstractMqttMessage {
    /**
     * Creates an empty packet of the given type.
     * @param messageType {@link MqttMessageType#PINGREQ} or {@link MqttMessageType#PINGRESP}
     */
    public MqttPingMessage(MqttMessageType messageType) {
        super(messageType);
        if (messageType != MqttMessageType.PINGREQ && messageType != MqttMessageType.PINGRESP) {
            throw new IllegalArgumentException("expected PINGREQ or PINGRESP");
        }
    }
}
