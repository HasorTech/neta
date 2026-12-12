/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import net.hasor.neta.codec.http.HttpProtocolConnectionException;

/**
 * 当对端 encoder stream 上的指令无效时抛出的异常。
 * <p>
 * 对应 RFC 9204 第 6 节的 {@code QPACK_ENCODER_STREAM_ERROR}，属于连接错误。
 * 只有解码端会抛出这个异常，因为它负责解释对端的 encoder stream。
 */
public class QpackEncoderStreamException extends HttpProtocolConnectionException {
    private static final long serialVersionUID = 1L;

    /**
     * 使用给定错误消息创建 encoder stream 异常。
     * @param message 错误消息
     */
    public QpackEncoderStreamException(String message) {
        super(Http3ErrorCode.QPACK_ENCODER_STREAM_ERROR, message);
    }
}
