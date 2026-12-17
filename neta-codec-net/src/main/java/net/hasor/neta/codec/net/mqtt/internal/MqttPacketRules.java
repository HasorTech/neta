/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt.internal;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.net.mqtt.MqttException;
import net.hasor.neta.codec.net.mqtt.MqttMessageType;
import net.hasor.neta.codec.net.mqtt.MqttReasonCode;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.*;

/** Constraints shared by both directions of a single MQTT packet. */
public final class MqttPacketRules {
    private MqttPacketRules() {
    }

    public static void validate(MqttMessage message, MqttVersion version) {
        MqttMessageType type = message.getMessageType();
        if (!type.isAllowedIn(version)) {
            throw MqttException.malformed(type + " is not available in " + version);
        }
        checkProperties(message.getProperties(), version, type, false);

        if (message instanceof MqttConnectMessage connect) {
            checkConnect(connect, version);
        } else if (message instanceof MqttPublishMessage publish) {
            MqttProperties properties = publish.getProperties();
            boolean alias = properties != null && properties.contains(MqttProperties.TOPIC_ALIAS);
            if (!alias || publish.getTopic() == null || !publish.getTopic().isEmpty()) {
                checkTopic(publish.getTopic());
            }
            if (publish.getQos().getCode() != 0) {
                checkPacketId(publish.getPacketId());
            } else if (publish.isDup()) {
                throw MqttException.malformed("DUP must be 0 for QoS 0");
            }
        } else if (message instanceof AbstractMqttReasonMessage reply) {
            checkReason(reply, version);
        } else if (message instanceof MqttSubscribeMessage subscribe) {
            checkPacketId(subscribe.getPacketId());
            if (subscribe.getSubscriptions().isEmpty()) {
                throw MqttException.malformed("SUBSCRIBE requires at least one filter");
            }
            for (MqttSubscribeMessage.Entry entry : subscribe.getSubscriptions()) {
                checkSubscription(entry, version);
            }
        } else if (message instanceof MqttUnsubscribeMessage unsubscribe) {
            checkPacketId(unsubscribe.getPacketId());
            if (unsubscribe.getTopicFilters().isEmpty()) {
                throw MqttException.malformed("UNSUBSCRIBE requires at least one filter");
            }
            for (String filter : unsubscribe.getTopicFilters()) {
                checkFilter(filter, version);
            }
        } else if (message instanceof MqttSubAckMessage ack) {
            checkPacketId(ack.getPacketId());
            checkReturnCodes(ack.getReturnCodes(), version, type);
        } else if (message instanceof MqttUnsubAckMessage ack) {
            checkPacketId(ack.getPacketId());
            checkReturnCodes(ack.getReturnCodes(), version, type);
        }
    }

    private static void checkProperties(MqttProperties properties, MqttVersion version, MqttMessageType type, boolean will) {
        if (properties != null && !properties.isEmpty()) {
            if (!version.hasProperties()) {
                throw MqttException.malformed("properties require MQTT 5");
            }
            properties.validateFor(type, will);
        }
    }

    private static void checkConnect(MqttConnectMessage connect, MqttVersion version) {
        if (connect.getKeepAlive() < 0 || connect.getKeepAlive() > 65535) {
            throw MqttException.malformed("Keep Alive out of range");
        }
        if (!version.hasProperties() && connect.getPassword() != null && connect.getUserName() == null) {
            throw MqttException.malformed("MQTT 3.x requires a user name with a password");
        }
        if (connect.getPassword() != null && connect.getPassword().length > 65535) {
            throw MqttException.malformed("password exceeds 65535 bytes");
        }
        if (connect.hasWill()) {
            checkTopic(connect.getWillTopic());
            checkProperties(connect.getWillProperties(), version, MqttMessageType.CONNECT, true);
            if (connect.getWillPayload() != null && connect.getWillPayload().length > 65535) {
                throw MqttException.malformed("will payload exceeds 65535 bytes");
            }
        } else if (connect.getWillQos().getCode() != 0 || connect.isWillRetain() || connect.getWillPayload() != null || connect.getWillProperties() != null) {
            throw MqttException.malformed("Will fields require a Will Topic");
        }
    }

    private static void checkReason(AbstractMqttReasonMessage reply, MqttVersion version) {
        MqttReasonCode reason = reply.getReasonCode();
        if (reply instanceof AbstractMqttPublishReply ack) {
            checkPacketId(ack.getPacketId());
        }
        if (reply instanceof MqttConnAckMessage ack && ack.isSessionPresent() && (reason != MqttReasonCode.SUCCESS || version == MqttVersion.MQTT_3_1)) {
            throw MqttException.malformed("invalid CONNACK Session Present flag");
        }
        if (version.hasProperties()) {
            if (reason == null || MqttReasonCode.of(reply.getMessageType(), reason.getCode()) != reason) {
                throw MqttException.malformed("invalid reason for " + reply.getMessageType());
            }
            // AUTH may omit the entire variable header for Success (3.15.2.1).
            MqttProperties properties = reply.getProperties();
            if (reply instanceof MqttAuthMessage && (reason != MqttReasonCode.SUCCESS || properties != null) && (properties == null || !properties.contains(MqttProperties.AUTHENTICATION_METHOD))) {
                throw MqttException.malformed("AUTH requires Authentication Method");
            }
        } else if (!(reply instanceof MqttConnAckMessage) && (reason == null || reason.getCode() != 0)) {
            throw MqttException.malformed("MQTT 3.x cannot carry this reason");
        }
    }

    private static void checkPacketId(int packetId) {
        if (packetId < 1 || packetId > 65535) {
            throw MqttException.malformed("packet identifier out of range: " + packetId);
        }
    }

    private static void checkReturnCodes(List<Integer> codes, MqttVersion version, MqttMessageType type) {
        if (type == MqttMessageType.UNSUBACK && !version.hasProperties()) {
            if (!codes.isEmpty()) {
                throw MqttException.malformed("MQTT 3.x UNSUBACK has no payload");
            }
            return;
        }
        if (codes.isEmpty()) {
            throw MqttException.malformed(type + " requires a return code");
        }
        for (int code : codes) {
            if (version.hasProperties()) {
                MqttReasonCode.of(type, code);
            } else if (code != 0 && code != 1 && code != 2 && code != 0x80) {
                throw MqttException.malformed("invalid SUBACK return code");
            }
        }
    }

    public static void checkTopic(String name) {
        if (StringUtils.isEmpty(name) || name.indexOf('+') >= 0 || name.indexOf('#') >= 0) {
            throw new MqttException(MqttReasonCode.TOPIC_NAME_INVALID, "expected a non-empty topic without wildcards");
        }
    }

    private static void checkSubscription(MqttSubscribeMessage.Entry entry, MqttVersion version) {
        boolean shared = checkFilter(entry.getTopic(), version);
        int options = entry.getOptions();
        int allowed = version.hasProperties() ? 0x3F : 0x03;
        if ((options & ~allowed) != 0 || (options & 3) == 3 || entry.getRetainHandling() == 3) {
            throw MqttException.malformed("invalid subscription options");
        }
        if (shared && entry.isNoLocal()) {
            throw new MqttException(MqttReasonCode.PROTOCOL_ERROR, "No Local is forbidden for shared subscriptions");
        }
    }

    private static boolean checkFilter(String filter, MqttVersion version) {
        if (StringUtils.isEmpty(filter)) {
            throw MqttException.malformed("empty topic filter");
        }
        // MQTT 5 shared filters start with a case-sensitive group name, then a normal filter.
        boolean shared = version.hasProperties() && filter.startsWith("$share/");
        int start = 0;
        if (shared) {
            int end = filter.indexOf('/', 7);
            if (end <= 7 || end == filter.length() - 1) {
                throw MqttException.malformed("empty share name or filter");
            }
            checkTopic(filter.substring(7, end));
            start = end + 1;
        }

        for (int i = start; i < filter.length(); i++) {
            char ch = filter.charAt(i);
            if (ch == '+' || ch == '#') {
                boolean left = i == start || filter.charAt(i - 1) == '/';
                boolean right = i + 1 == filter.length() || (ch == '+' && filter.charAt(i + 1) == '/');
                if (!left || !right) {
                    throw MqttException.malformed("invalid wildcard in topic filter");
                }
            }
        }
        return shared;
    }
}
