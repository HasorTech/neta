/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import java.util.Arrays;
import net.hasor.neta.codec.http.AbstractHttpEvent;

/**
 * 当远端发送 HTTP/3 GOAWAY 时发布的连接级优雅关闭信号。
 * 服务端发送请求流 ID，客户端发送 push ID。
 */
public class Http3GoawayEvent extends AbstractHttpEvent {
    private final long   goAwayId;
    private final long   errorCode;
    private final byte[] debugData;

    /**
     * 创建一个连接级 GOAWAY 事件。
     * @param goAwayId GOAWAY 帧携带的 ID
     * @param errorCode 协议错误码
     * @param debugData 调试数据
     */
    public Http3GoawayEvent(long goAwayId, long errorCode, byte[] debugData) {
        this.goAwayId = goAwayId;
        this.errorCode = errorCode;
        this.debugData = debugData == null ? new byte[0] : Arrays.copyOf(debugData, debugData.length);
    }

    /**
     * 返回 GOAWAY 帧携带的排他上界。ID 等于或大于该值的请求或 push 不会被对端处理。
     */
    public long goAwayId() {
        return this.goAwayId;
    }

    /**
     * 返回协议相关错误码；如果不存在则为 {@code 0}。
     */
    public long errorCode() {
        return this.errorCode;
    }

    /**
     * 返回可选调试负载；如果不存在则返回空数组。
     */
    public byte[] debugData() {
        return Arrays.copyOf(this.debugData, this.debugData.length);
    }
}
