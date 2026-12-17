/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.message;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;

/**
 * CONNECT packet: a client requests a connection to a server.
 * <p>
 * The optional fields follow the {@code null} convention. A User Name, a Password
 * or a Will is present when its main field is not {@code null}; for the Will that is
 * the Will Topic. The Password is Binary Data on the wire, it is not limited to text.
 * <p>
 * The version is written to the Protocol Name and Protocol Level of the packet. It
 * is {@code null} by default, in which case the encoder uses its default version.
 * @author 赵永春 (zyc@hasor.net)
 */
public final class MqttConnectMessage extends AbstractMqttMessage {
    private MqttVersion    version;
    private String         clientId = "";
    private boolean        cleanSession;
    private int            keepAlive;
    private MqttProperties properties;
    private MqttProperties willProperties;
    private String         willTopic;
    private byte[]         willPayload;
    private MqttQoS        willQos  = MqttQoS.AT_MOST_ONCE;
    private boolean        willRetain;
    private String         userName;
    private byte[]         password;

    /** Creates an empty CONNECT packet. */
    public MqttConnectMessage() {
        super(MqttMessageType.CONNECT);
    }

    /**
     * Returns the protocol version of the packet.
     * @return the protocol version, or {@code null} when the default version of the encoder is used
     */
    public MqttVersion getVersion() {
        return version;
    }

    /**
     * Sets the protocol version of the packet.
     * @param version the protocol version, {@code null} for the default version of the encoder
     */
    public void setVersion(MqttVersion version) {
        this.version = version;
    }

    /**
     * Returns the Client Identifier.
     * @return the Client Identifier
     */
    public String getClientId() {
        return clientId;
    }

    /**
     * Sets the Client Identifier.
     * @param clientId the Client Identifier
     */
    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    /**
     * Returns whether the session state of previous connections is discarded.
     * @return whether the Clean Session flag is set
     */
    public boolean isCleanSession() {
        return cleanSession;
    }

    /**
     * Sets whether the session state of previous connections is discarded.
     * @param cleanSession whether the Clean Session flag is set
     */
    public void setCleanSession(boolean cleanSession) {
        this.cleanSession = cleanSession;
    }

    /**
     * Returns the Keep Alive in seconds.
     * @return the Keep Alive
     */
    public int getKeepAlive() {
        return keepAlive;
    }

    /**
     * Sets the Keep Alive in seconds.
     * @param keepAlive the Keep Alive
     */
    public void setKeepAlive(int keepAlive) {
        this.keepAlive = keepAlive;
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
     * Returns the properties carried with the Will Message, MQTT 5.0 only.
     * @return the properties, or {@code null} when there are none
     */
    public MqttProperties getWillProperties() {
        return willProperties;
    }

    /**
     * Sets the properties carried with the Will Message, MQTT 5.0 only.
     * @param willProperties the properties, or {@code null} for none
     */
    public void setWillProperties(MqttProperties willProperties) {
        this.willProperties = willProperties;
    }

    /**
     * Returns whether the packet carries a Will Message.
     * @return {@code true} when a Will Topic is present
     */
    public boolean hasWill() {
        return willTopic != null;
    }

    /**
     * Returns the Will Topic.
     * @return the Will Topic, or {@code null} when there is no Will Message
     */
    public String getWillTopic() {
        return willTopic;
    }

    /**
     * Sets the Will Topic. Setting it adds the Will Message, setting {@code null} removes it.
     * @param willTopic the Will Topic, or {@code null}
     */
    public void setWillTopic(String willTopic) {
        this.willTopic = willTopic;
    }

    /**
     * Returns the Will Payload.
     * @return the Will Payload, or {@code null} when there is none
     */
    public byte[] getWillPayload() {
        return willPayload;
    }

    /**
     * Sets the Will Payload.
     * @param willPayload the Will Payload, or {@code null} for none
     */
    public void setWillPayload(byte[] willPayload) {
        this.willPayload = willPayload;
    }

    /**
     * Returns the QoS level the Will Message is published with.
     * @return the QoS level of the Will Message
     */
    public MqttQoS getWillQos() {
        return willQos;
    }

    /**
     * Sets the QoS level the Will Message is published with.
     * @param willQos the QoS level of the Will Message
     */
    public void setWillQos(MqttQoS willQos) {
        this.willQos = willQos;
    }

    /**
     * Returns whether the Will Message is published as a retained message.
     * @return whether the Will Retain flag is set
     */
    public boolean isWillRetain() {
        return willRetain;
    }

    /**
     * Sets whether the Will Message is published as a retained message.
     * @param willRetain whether the Will Retain flag is set
     */
    public void setWillRetain(boolean willRetain) {
        this.willRetain = willRetain;
    }

    /**
     * Returns the User Name.
     * @return the User Name, or {@code null} when there is none
     */
    public String getUserName() {
        return userName;
    }

    /**
     * Sets the User Name.
     * @param userName the User Name, or {@code null} for none
     */
    public void setUserName(String userName) {
        this.userName = userName;
    }

    /**
     * Returns the Password.
     * @return the Password, or {@code null} when there is none
     */
    public byte[] getPassword() {
        return password;
    }

    /**
     * Sets the Password.
     * @param password the Password, or {@code null} for none
     */
    public void setPassword(byte[] password) {
        this.password = password;
    }

    @Override
    public String toString() {
        return "MqttConnectMessage{version=" + version + ", clientId=" + clientId + ", cleanSession=" + cleanSession//
                + ", keepAlive=" + keepAlive + ", hasWill=" + hasWill() + ", willQos=" + willQos + ", willRetain=" + willRetain//
                + ", userName=" + userName + ", hasPassword=" + (this.password != null) + '}';
    }
}
