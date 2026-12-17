/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;

/**
 * Quality of Service level of a PUBLISH packet.
 * @author 赵永春 (zyc@hasor.net)
 */
public enum MqttQoS {
    /** At most once: the message is delivered once or not at all. */
    AT_MOST_ONCE(0),
    /** At least once: the message is always delivered at least once. */
    AT_LEAST_ONCE(1),
    /** Exactly once: the message is always delivered exactly once. */
    EXACTLY_ONCE(2);

    private final int code;

    MqttQoS(int code) {
        this.code = code;
    }

    /**
     * Returns the QoS level code.
     * @return the QoS level code
     */
    public int getCode() {
        return code;
    }

    /**
     * Resolves a QoS level code.
     * @param code QoS level code
     * @return the matching QoS level, or {@code null} when the code is 3
     */
    public static MqttQoS of(int code) {
        for (MqttQoS qos : values()) {
            if (qos.code == code) {
                return qos;
            }
        }
        return null;
    }
}
