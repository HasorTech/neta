/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
/**
 * RFC 9114 第 6.2 节定义的 HTTP/3 单向 stream 类型。
 * <p>
 * 单向 stream 的第一个可变长整数是 stream type，它决定了 stream 余下数据的格式：
 * <ul>
 * <li>control stream（0x00）：HTTP/3 frame，用于 SETTINGS、GOAWAY 等连接级 frame。</li>
 * <li>push stream（0x01）：先是 Push ID，然后是被推送的响应。</li>
 * <li>QPACK encoder stream（0x02）和 decoder stream（0x03）：没有帧边界的 QPACK 指令，
 *     定义见 RFC 9204 第 4.2 节。</li>
 * </ul>
 * <p>
 * 形如 0x1f * N + 0x21 的类型是保留值，用于练习“忽略未知类型”的要求，收到后不能赋予任何含义。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3FrameType
 */
public final class Http3StreamType {
    /** 双向请求 stream，frame 解码器用它表示 stream type 尚未确定或者 stream 不是单向的。 */
    public static final long REQUEST       = -1L;
    /** control stream（0x00）。 */
    public static final long CONTROL       = 0x00;
    /** push stream（0x01）。 */
    public static final long PUSH          = 0x01;
    /** QPACK encoder stream（0x02）。 */
    public static final long QPACK_ENCODER = 0x02;
    /** QPACK decoder stream（0x03）。 */
    public static final long QPACK_DECODER = 0x03;

    private Http3StreamType() {
    }

    /**
     * 判断 stream 类型是否属于 RFC 9114 第 6.2.3 节的保留值。
     * 保留值的规则为 0x1f * N + 0x21。
     * @param type stream 类型
     * @return 命中保留规则时返回 {@code true}
     */
    public static boolean isReserved(long type) {
        return type >= 0x21 && ((type - 0x21) % 0x1f) == 0;
    }

    /**
     * 判断一种单向 stream 类型上是否承载 HTTP/3 frame。其余类型的 stream 不按 frame 解析。
     * @param type stream 类型
     * @return control stream 或 push stream 返回 {@code true}
     */
    public static boolean isFramed(long type) {
        return type == CONTROL || type == PUSH;
    }

    /**
     * 判断一种单向 stream 类型是否是 HTTP/3 连接正常工作所必需的，它被关闭或重置都属于连接错误。
     * @param type stream 类型
     * @return control stream、QPACK encoder stream 或 decoder stream 返回 {@code true}
     */
    public static boolean isCritical(long type) {
        return type == CONTROL || type == QPACK_ENCODER || type == QPACK_DECODER;
    }

    /**
     * 返回指定 stream 类型的可读名称。
     * @param type stream 类型
     * @return 类型名称
     */
    public static String name(long type) {
        if (type == REQUEST) {
            return "REQUEST";
        }
        if (type == CONTROL) {
            return "CONTROL";
        }
        if (type == PUSH) {
            return "PUSH";
        }
        if (type == QPACK_ENCODER) {
            return "QPACK_ENCODER";
        }
        if (type == QPACK_DECODER) {
            return "QPACK_DECODER";
        }
        if (isReserved(type)) {
            return "RESERVED(0x" + Long.toHexString(type) + ")";
        }
        return "UNKNOWN(0x" + Long.toHexString(type) + ")";
    }
}
