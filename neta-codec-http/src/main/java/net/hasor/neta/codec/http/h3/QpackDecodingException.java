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
 * 当字段区段无效，导致 QPACK 解码失败时抛出的异常。
 * <p>
 * 对应 RFC 9204 第 6 节的 {@code QPACK_DECOMPRESSION_FAILED}。该错误属于连接错误：
 * 解码器无法继续解释这个字段区段，压缩状态已不可信。
 */
public class QpackDecodingException extends HttpProtocolConnectionException {
    private static final long serialVersionUID = 1L;

    /**
     * 使用给定错误消息创建 QPACK 解码异常。
     * @param message 错误消息
     */
    public QpackDecodingException(String message) {
        super(Http3ErrorCode.QPACK_DECOMPRESSION_FAILED, message);
    }

    /**
     * 使用给定错误消息和原因创建 QPACK 解码异常。
     * @param message 错误消息
     * @param cause 根本原因
     */
    public QpackDecodingException(String message, Throwable cause) {
        super(Http3ErrorCode.QPACK_DECOMPRESSION_FAILED, message, cause);
    }
}
