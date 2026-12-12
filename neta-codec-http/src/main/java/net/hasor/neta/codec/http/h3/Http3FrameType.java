/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
/**
 * RFC 9114 第 7.2 节定义的 HTTP/3 frame 类型常量。
 * <p>
 * HTTP/3 frame 在 QUIC stream 上交换。每个 frame 都以类型和长度字段开头，两者都使用 QUIC 可变长整数编码。
 * <p>
 * frame 格式：
 * <pre>
 * HTTP/3 Frame {
 * Type (i),
 * Length (i),
 * Frame Payload (..),
 * }
 * </pre>
 * <p>
 * 每个 frame 能出现在哪种 stream 上由 RFC 9114 第 7 节的表 1 规定，这里用 {@link #allowedOn} 表达：
 * <ul>
 * <li>DATA、HEADERS：请求 stream 和 push stream。</li>
 * <li>PUSH_PROMISE：只有请求 stream。</li>
 * <li>SETTINGS、GOAWAY、MAX_PUSH_ID、CANCEL_PUSH：只有 control stream，其中 SETTINGS 只能是 control stream 的第一个 frame。</li>
 * <li>保留类型和未知类型：三种 stream 都可以。</li>
 * </ul>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3StreamType
 */
public final class Http3FrameType {
    /** DATA frame（0x00），承载任意长度的字节序列。 */
    public static final long DATA         = 0x00;
    /** HEADERS frame（0x01），承载使用 QPACK 编码的 HTTP 字段区段。 */
    public static final long HEADERS      = 0x01;
    /** CANCEL_PUSH frame（0x03），用于取消某个服务端 push。 */
    public static final long CANCEL_PUSH  = 0x03;
    /** SETTINGS frame（0x04），用于传递配置参数。 */
    public static final long SETTINGS     = 0x04;
    /** PUSH_PROMISE frame（0x05），承载服务端 push 使用的请求头区段。 */
    public static final long PUSH_PROMISE = 0x05;
    /** GOAWAY frame（0x07），用于发起连接级优雅关闭。 */
    public static final long GOAWAY       = 0x07;
    /** MAX_PUSH_ID frame（0x0d），用于限制服务端可使用的最大 push ID。 */
    public static final long MAX_PUSH_ID  = 0x0d;

    /** 在 HTTP/2 中使用过、在 HTTP/3 中没有对应 frame 的类型，见 RFC 9114 第 11.2.1 节的表 2。 */
    private static final long[] HTTP2_RESERVED = { 0x02, 0x06, 0x08, 0x09 };

    /** 各类型 frame 允许出现的 stream：0x1 表示请求 stream，0x2 表示 push stream，0x4 表示 control stream。 */
    private static final int[]  ALLOWED      = new int[16];
    /** 只能出现在 control stream 上的 frame，它们的内容由连接层解释。 */
    private static final long[] CONTROL_ONLY = { CANCEL_PUSH, SETTINGS, GOAWAY, MAX_PUSH_ID };

    static {
        ALLOWED[(int) DATA] = 0x03;
        ALLOWED[(int) HEADERS] = 0x03;
        ALLOWED[(int) CANCEL_PUSH] = 0x04;
        ALLOWED[(int) SETTINGS] = 0x04;
        ALLOWED[(int) PUSH_PROMISE] = 0x01;
        ALLOWED[(int) GOAWAY] = 0x04;
        ALLOWED[(int) MAX_PUSH_ID] = 0x04;
    }

    private Http3FrameType() {
    }

    /**
     * 判断 frame 类型是否是 RFC 9114 第 7.2 节定义的七种 frame 之一。
     * @param type frame 类型
     * @return 是已定义类型时返回 {@code true}
     */
    public static boolean isKnown(long type) {
        return type >= 0 && type < ALLOWED.length && ALLOWED[(int) type] != 0;
    }

    /**
     * 判断 frame 类型是否属于保留值。
     * 保留值的规则为 0x1f * N + 0x21，这些 frame 没有语义，收到后必须忽略。
     * @param type frame 类型
     * @return 命中保留规则时返回 {@code true}
     */
    public static boolean isReserved(long type) {
        return type >= 0x21 && ((type - 0x21) % 0x1f) == 0;
    }

    /**
     * 判断 frame 类型是否是 HTTP/2 定义过、在 HTTP/3 中被保留的类型（PRIORITY、PING、WINDOW_UPDATE、CONTINUATION）。
     * 这些 frame MUST NOT 被发送，收到必须按 H3_FRAME_UNEXPECTED 处理。
     * @param type frame 类型
     * @return 命中时返回 {@code true}
     */
    public static boolean isHttp2Reserved(long type) {
        for (long reserved : HTTP2_RESERVED) {
            if (type == reserved) {
                return true;
            }
        }
        return false;
    }

    /**
     * 判断 frame 类型是否是只在 control stream 上出现的连接级 frame。
     * @param type frame 类型
     * @return CANCEL_PUSH、SETTINGS、GOAWAY 或 MAX_PUSH_ID 返回 {@code true}
     */
    public static boolean isControlOnly(long type) {
        for (long control : CONTROL_ONLY) {
            if (type == control) {
                return true;
            }
        }
        return false;
    }

    /**
     * 判断某种 frame 是否允许出现在给定类型的 stream 上，见 RFC 9114 第 7 节的表 1。
     * 保留类型和未知类型可以出现在任何承载 frame 的 stream 上。
     * @param type frame 类型
     * @param streamType stream 类型，取值见 {@link Http3StreamType}
     * @return 允许时返回 {@code true}
     */
    public static boolean allowedOn(long type, long streamType) {
        if (isHttp2Reserved(type)) {
            return false;
        }
        int streamBit;
        if (streamType == Http3StreamType.REQUEST) {
            streamBit = 0x01;
        } else if (streamType == Http3StreamType.PUSH) {
            streamBit = 0x02;
        } else if (streamType == Http3StreamType.CONTROL) {
            streamBit = 0x04;
        } else {
            // QPACK encoder stream 和 decoder stream 不承载 HTTP/3 frame。
            return false;
        }

        if (type < 0 || type >= ALLOWED.length) {
            return true; // unknown frame types may appear on any stream that carries frames
        }
        int allowed = ALLOWED[(int) type];
        return allowed == 0 || (allowed & streamBit) != 0;
    }

    /**
     * 返回指定 frame 类型的可读名称。
     * @param type frame 类型
     * @return 类型名称
     */
    public static String name(long type) {
        if (type == DATA) {
            return "DATA";
        }
        if (type == HEADERS) {
            return "HEADERS";
        }
        if (type == CANCEL_PUSH) {
            return "CANCEL_PUSH";
        }
        if (type == SETTINGS) {
            return "SETTINGS";
        }
        if (type == PUSH_PROMISE) {
            return "PUSH_PROMISE";
        }
        if (type == GOAWAY) {
            return "GOAWAY";
        }
        if (type == MAX_PUSH_ID) {
            return "MAX_PUSH_ID";
        }
        if (isReserved(type)) {
            return "RESERVED(0x" + Long.toHexString(type) + ")";
        }
        if (isHttp2Reserved(type)) {
            return "HTTP2_RESERVED(0x" + Long.toHexString(type) + ")";
        }
        return "UNKNOWN(0x" + Long.toHexString(type) + ")";
    }
}
