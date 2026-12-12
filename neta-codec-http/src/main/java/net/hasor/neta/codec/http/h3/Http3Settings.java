/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import net.hasor.neta.channel.transport.quic.QuicVarInt;

/**
 * RFC 9114 第 7.2.4.1 节定义的 HTTP/3 settings。
 * <p>
 * HTTP/3 的 settings 会在连接建立初期通过 control stream 发送。
 * 与 HTTP/2 不同，HTTP/3 不包含流控 settings（由 QUIC 负责），也不提供 server push 开关。
 * <p>
 * 满足公式 0x1f * N + 0x21 的 settings ID 属于保留值，必须按未知值处理（greasing）。
 */
public class Http3Settings {
    /** 默认本地 QPACK 动态表容量。 */
    public static final long DEFAULT_LOCAL_QPACK_MAX_TABLE_CAPACITY = 4096;
    /** 默认本地 field section 大小限制。 */
    public static final long DEFAULT_LOCAL_MAX_FIELD_SECTION_SIZE   = 65536;
    /** 默认本地 QPACK blocked streams 数。 */
    public static final long DEFAULT_LOCAL_QPACK_BLOCKED_STREAMS    = 0;
    /** QPACK 最大动态表容量（0x01），默认值为 0。 */
    public static final long SETTINGS_QPACK_MAX_TABLE_CAPACITY      = 0x01;
    /** header field section 最大大小（0x06），默认不限。 */
    public static final long SETTINGS_MAX_FIELD_SECTION_SIZE        = 0x06;
    /** QPACK 最大 blocked streams 数（0x07），默认值为 0。 */
    public static final long SETTINGS_QPACK_BLOCKED_STREAMS         = 0x07;
    /** 启用 extended CONNECT（0x08，见 RFC 9220），默认值为 0（禁用）。 */
    public static final long SETTINGS_ENABLE_CONNECT_PROTOCOL       = 0x08;
    /** 保留的 setting 标识，规则为 0x1f * N + 0x21，只用于 greasing，没有语义。 */
    public static final long SETTINGS_GREASE                        = 0x21;

    /** 在 HTTP/2 中使用过、在 HTTP/3 中没有对应项而被保留的 setting，见 RFC 9114 第 11.2.2 节的表 3。 */
    private static final long[] HTTP2_RESERVED = { 0x00, 0x02, 0x03, 0x04, 0x05 };

    private long    qpackMaxTableCapacity = 0;
    private long    maxFieldSectionSize   = Long.MAX_VALUE;
    private long    qpackBlockedStreams   = 0;
    private boolean enableConnectProtocol = false;

    public Http3Settings() {
    }

    /**
     * 拷贝构造方法。
     * @param other 源 settings
     */
    public Http3Settings(Http3Settings other) {
        this.qpackMaxTableCapacity = other.qpackMaxTableCapacity;
        this.maxFieldSectionSize = other.maxFieldSectionSize;
        this.qpackBlockedStreams = other.qpackBlockedStreams;
        this.enableConnectProtocol = other.enableConnectProtocol;
    }

    /**
     * 构造当前端点用于初始化 HTTP/3 编解码栈的本地参数。
     * <p>
     * 这里保留现有实现默认值：QPACK 表容量为 4096，field section 上限为 65536。
     * 服务端默认额外打开 extended CONNECT 能力，便于后续统一用于 SETTINGS 广播。
     * @param serverMode 是否为服务端模式
     * @return 本地初始化 settings
     */
    public static Http3Settings defaultLocalSettings(boolean serverMode) {
        return defaultLocalSettings(serverMode, DEFAULT_LOCAL_QPACK_MAX_TABLE_CAPACITY, DEFAULT_LOCAL_MAX_FIELD_SECTION_SIZE, DEFAULT_LOCAL_QPACK_BLOCKED_STREAMS);
    }

    /**
     * 构造当前端点用于初始化 HTTP/3 编解码栈的本地参数。
     * @param serverMode 是否为服务端模式
     * @param qpackMaxTableCapacity 本地 QPACK 动态表容量
     * @param maxFieldSectionSize 本地最大 field section 大小
     * @param qpackBlockedStreams 本地允许的 QPACK blocked streams 数
     * @return 本地初始化 settings
     */
    public static Http3Settings defaultLocalSettings(boolean serverMode, long qpackMaxTableCapacity, long maxFieldSectionSize, long qpackBlockedStreams) {
        Http3Settings settings = new Http3Settings();
        settings.qpackMaxTableCapacity(qpackMaxTableCapacity);
        settings.maxFieldSectionSize(maxFieldSectionSize);
        settings.qpackBlockedStreams(qpackBlockedStreams);
        if (serverMode) {
            settings.enableConnectProtocol(true);
        }
        return settings;
    }

    /** Wire values used by the SETTINGS encoder and session resumption. */
    public Map<Long, Long> advertisedValues() {
        Map<Long, Long> values = new LinkedHashMap<>(4);
        values.put(SETTINGS_QPACK_MAX_TABLE_CAPACITY, this.qpackMaxTableCapacity);
        if (this.maxFieldSectionSize != Long.MAX_VALUE) {
            values.put(SETTINGS_MAX_FIELD_SECTION_SIZE, this.maxFieldSectionSize);
        }
        values.put(SETTINGS_QPACK_BLOCKED_STREAMS, this.qpackBlockedStreams);
        if (this.enableConnectProtocol) {
            values.put(SETTINGS_ENABLE_CONNECT_PROTOCOL, 1L);
        }
        return Collections.unmodifiableMap(values);
    }

    /**
     * SETTINGS frame 的负载：全部通告值，再加一个保留的 grease setting。
     * <p>
     * RFC 9114 第 7.2.4.1 节要求终端在 SETTINGS frame 中带上至少一个保留的 setting。
     * @return 成对的可变长整数：setting 标识和 setting 值
     */
    public byte[] settingsPayload() {
        Map<Long, Long> values = new LinkedHashMap<>(this.advertisedValues());
        values.put(SETTINGS_GREASE, 1L);
        int size = 0;
        for (Map.Entry<Long, Long> entry : values.entrySet()) {
            size += QuicVarInt.encodedLength(entry.getKey()) + QuicVarInt.encodedLength(entry.getValue());
        }
        byte[] payload = new byte[size];
        int offset = 0;
        for (Map.Entry<Long, Long> entry : values.entrySet()) {
            offset += QuicVarInt.encodeTo(payload, offset, entry.getKey());
            offset += QuicVarInt.encodeTo(payload, offset, entry.getValue());
        }
        return payload;
    }

    /**
     * 判断 setting ID 是否为保留值（greasing）。
     * 保留 ID 的规则为：0x1f * N + 0x21。
     * @param id setting ID
     * @return 命中保留规则时返回 {@code true}
     */
    public static boolean isReservedSetting(long id) {
        return id >= 0x21 && ((id - 0x21) % 0x1f) == 0;
    }

    /**
     * 判断 setting ID 是否是在 HTTP/2 中使用过、在 HTTP/3 中被保留的值。
     * 这些 setting MUST NOT 被发送，收到必须按 H3_SETTINGS_ERROR 处理。
     * @param id setting ID
     * @return 命中时返回 {@code true}
     */
    public static boolean isHttp2Reserved(long id) {
        for (long reserved : HTTP2_RESERVED) {
            if (id == reserved) {
                return true;
            }
        }
        return false;
    }

    /**
     * 返回对端的 settings 中指定的 setting 值。
     * @param settingId setting 标识
     * @return setting 值，对端没有发送该 setting 时返回默认值
     */
    public long setting(long settingId) {
        if (settingId == SETTINGS_QPACK_MAX_TABLE_CAPACITY) {
            return this.qpackMaxTableCapacity;
        }
        if (settingId == SETTINGS_MAX_FIELD_SECTION_SIZE) {
            return this.maxFieldSectionSize;
        }
        if (settingId == SETTINGS_QPACK_BLOCKED_STREAMS) {
            return this.qpackBlockedStreams;
        }
        if (settingId == SETTINGS_ENABLE_CONNECT_PROTOCOL) {
            return this.enableConnectProtocol ? 1 : 0;
        }
        return 0;
    }

    /**
     * 返回 QPACK 最大表容量。
     */
    public long qpackMaxTableCapacity() {
        return qpackMaxTableCapacity;
    }

    /**
     * 设置 QPACK 最大表容量。
     * @param value 新值
     * @return 当前 settings
     */
    public Http3Settings qpackMaxTableCapacity(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("invalid QPACK_MAX_TABLE_CAPACITY: " + value);
        }

        this.qpackMaxTableCapacity = value;
        return this;
    }

    /**
     * 返回最大 field section 大小。
     */
    public long maxFieldSectionSize() {
        return maxFieldSectionSize;
    }

    /**
     * 设置最大 field section 大小。
     * @param value 新值
     * @return 当前 settings
     */
    public Http3Settings maxFieldSectionSize(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("invalid MAX_FIELD_SECTION_SIZE: " + value);
        }

        this.maxFieldSectionSize = value;
        return this;
    }

    /**
     * 返回 QPACK blocked streams 数。
     */
    public long qpackBlockedStreams() {
        return qpackBlockedStreams;
    }

    /**
     * 设置 QPACK blocked streams 数。
     * @param value 新值
     * @return 当前 settings
     */
    public Http3Settings qpackBlockedStreams(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("invalid QPACK_BLOCKED_STREAMS: " + value);
        }

        this.qpackBlockedStreams = value;
        return this;
    }

    /**
     * 返回适用于本地 QPACK 编码器/解码器的动态表容量。
     */
    public int localQpackMaxTableCapacity() {
        if (this.qpackMaxTableCapacity > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("local QPACK_MAX_TABLE_CAPACITY exceeds implementation limit: " + this.qpackMaxTableCapacity);
        }
        return (int) this.qpackMaxTableCapacity;
    }

    /**
     * 返回适用于本地 QPACK 解码器的 field section 大小上限。
     */
    public int localMaxFieldSectionSize() {
        if (this.maxFieldSectionSize >= Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        return (int) this.maxFieldSectionSize;
    }

    /**
     * 返回是否启用 connect protocol。
     */
    public boolean enableConnectProtocol() {
        return enableConnectProtocol;
    }

    /**
     * 设置是否启用 connect protocol。
     * @param value 是否启用
     * @return 当前 settings
     */
    public Http3Settings enableConnectProtocol(boolean value) {
        this.enableConnectProtocol = value;
        return this;
    }

    /**
     * 按 setting ID 应用一个 setting。
     * @param settingId setting 标识
     * @param value setting 值
     */
    public void applySetting(long settingId, long value) {
        if (settingId == SETTINGS_QPACK_MAX_TABLE_CAPACITY) {
            qpackMaxTableCapacity(value);
        } else if (settingId == SETTINGS_MAX_FIELD_SECTION_SIZE) {
            maxFieldSectionSize(value);
        } else if (settingId == SETTINGS_QPACK_BLOCKED_STREAMS) {
            qpackBlockedStreams(value);
        } else if (settingId == SETTINGS_ENABLE_CONNECT_PROTOCOL) {
            enableConnectProtocol(value != 0);
        }
        // Unknown settings are ignored per RFC 9114 §7.2.4
    }
}
