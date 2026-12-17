/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import net.hasor.neta.channel.ProtoContext;

/**
 * State shared by the MQTT handlers of one connection.
 * <p>
 * It is attached to the root context of the channel and records the protocol
 * version negotiated for the connection. The decoder records the version when it
 * decodes a CONNECT packet, the encoder records it when it encodes one. Every
 * other packet is then encoded and decoded with that version, so the packets a
 * server sends back follow the version of the client without further setup.
 * <pre>
 *   MqttContext context = MqttContext.get(ctx);
 *   if (context.getVersion() == MqttVersion.MQTT_5) {
 *       ...
 *   }
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @see MqttDecoder
 * @see MqttEncoder
 */
public final class MqttContext {
    private volatile MqttVersion version;

    /**
     * Returns the context of the connection, attaching a new one when there is none.
     * @param context protocol context of the connection
     * @return the context of the connection
     */
    public static MqttContext get(ProtoContext context) {
        MqttContext mqttContext = find(context);
        if (mqttContext == null) {
            context.rootContext(MqttContext.class, new MqttContext());
            // Another handler of the same connection may have attached its context first.
            mqttContext = find(context);
        }
        return mqttContext;
    }

    /**
     * Returns the context of the connection.
     * @param context protocol context of the connection
     * @return the context of the connection, or {@code null} when none is attached
     */
    public static MqttContext find(ProtoContext context) {
        return context.rootContext(MqttContext.class);
    }

    /**
     * Returns the negotiated protocol version.
     * @return the negotiated protocol version, or {@code null} before a CONNECT packet was processed
     */
    public MqttVersion getVersion() {
        return version;
    }

    /**
     * Sets the negotiated protocol version.
     * @param version the negotiated protocol version
     */
    public void setVersion(MqttVersion version) {
        this.version = version;
    }
}
