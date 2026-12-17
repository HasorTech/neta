/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import net.hasor.cobble.StringUtils;

/**
 * MQTT protocol versions that the codec can encode and decode.
 * <p>
 * The version of a connection is identified by the Protocol Name and Protocol Level
 * carried by its CONNECT packet. Every other packet of the connection follows it.
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttContext
 */
public enum MqttVersion {
    /** MQTT 3.1: protocol name {@code MQIsdp}, protocol level 3. */
    MQTT_3_1(3, "MQIsdp"),
    /** MQTT 3.1.1: protocol name {@code MQTT}, protocol level 4. */
    MQTT_3_1_1(4, "MQTT"),
    /** MQTT 5.0: protocol name {@code MQTT}, protocol level 5. */
    MQTT_5(5, "MQTT");

    private final int    protocolLevel;
    private final String protocolName;

    MqttVersion(int protocolLevel, String protocolName) {
        this.protocolLevel = protocolLevel;
        this.protocolName = protocolName;
    }

    /**
     * Returns the protocol level written to the CONNECT packet.
     * @return the protocol level
     */
    public int getProtocolLevel() {
        return protocolLevel;
    }

    /**
     * Returns the protocol name written to the CONNECT packet.
     * @return the protocol name
     */
    public String getProtocolName() {
        return protocolName;
    }

    /**
     * Returns whether this version carries Properties and Reason Codes.
     * @return {@code true} for MQTT 5.0
     */
    public boolean hasProperties() {
        return this == MQTT_5;
    }

    /**
     * Resolves the version for a Protocol Name and Protocol Level pair.
     * @param protocolName protocol name read from a CONNECT packet
     * @param protocolLevel protocol level read from a CONNECT packet
     * @return the matching version, or {@code null} when the pair is not defined by any specification
     */
    public static MqttVersion fromProtocol(String protocolName, int protocolLevel) {
        for (MqttVersion version : values()) {
            if (version.protocolLevel == protocolLevel && StringUtils.equals(version.protocolName, protocolName)) {
                return version;
            }
        }
        return null;
    }
}
