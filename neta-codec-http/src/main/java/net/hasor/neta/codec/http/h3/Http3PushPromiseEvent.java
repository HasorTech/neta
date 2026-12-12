/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.neta.codec.http.h3;
import net.hasor.neta.codec.http.AbstractHttpEvent;
import net.hasor.neta.codec.http.HttpHeaders;

/**
 * 服务端推送的承诺，对应 RFC 9114 第 4.6 节的 PUSH_PROMISE frame。
 * <p>
 * 服务端的应用在请求 stream 上发出这个事件来承诺一次推送，Push ID 传 {@code -1} 时由连接层分配：
 * <pre>{@code
 * channel.fireEvent(Http3PushPromiseEvent.class, new Http3PushPromiseEvent(streamId, -1, request));
 * }</pre>
 * 随后用 {@link Http3Context#openPushStream(long)} 打开 push stream，在它上面写入被推送的响应。
 * <p>
 * 客户端收到服务端的承诺时，编解码器在收到 PUSH_PROMISE 的请求 stream 上发出同一类型的事件，
 * 它的 {@link #headers()} 归事件所有。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 */
public class Http3PushPromiseEvent extends AbstractHttpEvent {
    private       long        pushId;
    private final HttpHeaders headers;
    private final boolean     ownsHeaders;

    /**
     * 创建一个服务端推送的承诺。
     * @param requestStreamId 发起推送的请求 stream ID
     * @param pushId Push ID，{@code -1} 表示由连接层分配
     * @param headers 被推送请求的请求头，向调用方借用；服务端的应用必须选择自己有权限的 origin
     */
    public Http3PushPromiseEvent(long requestStreamId, long pushId, HttpHeaders headers) {
        this.streamId(requestStreamId);
        this.pushId = pushId;
        this.headers = headers;
        this.ownsHeaders = false;
    }

    private Http3PushPromiseEvent(long requestStreamId, long pushId, HttpHeaders headers, boolean ownsHeaders) {
        this.streamId(requestStreamId);
        this.pushId = pushId;
        this.headers = headers;
        this.ownsHeaders = ownsHeaders;
    }

    /**
     * 连接层为 {@code pushId < 0} 的事件分配了 Push ID 之后，把结果写回事件。
     * @param pushId 分配到的 Push ID
     */
    void allocatedPushId(long pushId) {
        this.pushId = pushId;
    }

    static Http3PushPromiseEvent received(long requestStreamId, long pushId, HttpHeaders headers) {
        return new Http3PushPromiseEvent(requestStreamId, pushId, headers, true);
    }

    /**
     * 返回这次推送的 Push ID。
     */
    public long pushId() {
        return this.pushId;
    }

    /**
     * 返回被推送请求的请求头。
     */
    public HttpHeaders headers() {
        return this.headers;
    }

    @Override
    protected void doRelease() {
        if (this.ownsHeaders) {
            this.headers.release();
        }
        super.doRelease();
    }

    @Override
    public String toString() {
        return "Http3PushPromiseEvent{streamId=" + this.streamId() + ", pushId=" + this.pushId + ", headerCount=" + this.headers.headerSize() + '}';
    }
}
