/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.bytebuf.ReferenceHolder;
import net.hasor.neta.codec.net.mqtt.MqttFixedHeader;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;

/**
 * Base interface of the MQTT control packets.
 * <p>
 * A message is reference counted. The payload of a {@link MqttPublishMessage} is a
 * {@link net.hasor.neta.bytebuf.ByteBuf} that belongs to the message and is released
 * together with it, so a consumer that has taken a message out of the pipeline calls
 * {@link #release()} once it no longer needs it. A message that stays behind in a queue
 * is released by the queue.
 * @author 赵永春 (zyc@hasor.net)
 * @see AbstractMqttMessage
 */
public interface MqttMessage extends ReferenceHolder {
    /**
     * Returns the fixed header of the packet.
     * @return the fixed header
     */
    MqttFixedHeader getFixedHeader();

    /** MQTT 5 properties, or null when omitted or the packet has no properties. */
    default MqttProperties getProperties() {
        return null;
    }

    /**
     * Returns the packet type.
     * @return the packet type
     */
    default MqttMessageType getMessageType() {
        return getFixedHeader().messageType();
    }

    @Override
    MqttMessage retain();

    @Override
    MqttMessage retain(int increment);
}
