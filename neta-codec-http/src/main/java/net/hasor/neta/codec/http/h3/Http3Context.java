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
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.http.HttpProtocolStateException;

/**
 * HTTP/3 连接的协议上下文：一个 QUIC 连接对应一个，属于这条连接的每个 stream 管线都可以读到它。
 * <p>
 * 在连接或 stream 上通过 {@code context.context(Http3Context.class)} 读取协议状态，
 * 并发送 GOAWAY、管理服务端推送。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3ConnectionHandler
 */
public interface Http3Context {
    /** 客户端 GOAWAY 可以携带的最大 Push ID。 */
    long MAX_CLIENT_GOAWAY = 0x3FFFFFFFFFFFFFFFL;
    /** 服务端 GOAWAY 可以携带的最大请求 stream ID。 */
    long MAX_SERVER_GOAWAY = 0x3FFFFFFFFFFFFFCL;

    /**
     * 当已收到远端 SETTINGS frame 时返回 {@code true}。
     * <p>
     * SETTINGS 到达之前对端各 setting 取协议默认值，可以据此发送消息，见 RFC 9114 第 7.2.4.2 节。
     */
    boolean isReady();

    /** 等待对端 SETTINGS 生效。取消等待不会影响连接或其他调用方。 */
    Future<Void> whenPeerSettingsReceived();

    /**
     * 如果当前端点是服务端则返回 {@code true}。
     */
    boolean isServer();

    /**
     * 如果当前端点是客户端则返回 {@code true}。
     */
    boolean isClient();

    /**
     * 返回目前已经收到的最大的请求 stream ID；还没有请求时返回 0。
     */
    long lastStreamId();

    /**
     * 返回远端当前生效的 SETTINGS_MAX_FIELD_SECTION_SIZE 值。
     * 未显式发送时保持 RFC 默认值 {@link Long#MAX_VALUE}，表示不限制。
     */
    long maxFieldSectionSize();

    /**
     * 返回远端当前生效的 QPACK_MAX_TABLE_CAPACITY 值。
     * 未显式发送时保持 RFC 默认值 0。
     */
    long qpackMaxTableCapacity();

    /**
     * 返回远端当前生效的 QPACK_BLOCKED_STREAMS 值。
     * 未显式发送时保持 RFC 默认值 0。
     */
    long qpackBlockedStreams();

    /**
     * 远端是否通过 SETTINGS_ENABLE_CONNECT_PROTOCOL 允许 extended CONNECT（RFC 9220）。
     */
    boolean enableConnectProtocol();

    /**
     * 返回对端 GOAWAY frame 中的标识：服务端发出的是请求 stream ID，客户端发出的是 Push ID。
     * 没有收到过 GOAWAY 时返回 -1。
     * <p>
     * 收到 GOAWAY 之后不能再在这条连接上发起新的请求或承诺新的推送，见 RFC 9114 第 5.2 节。
     */
    long goAwayId();

    /**
     * 返回导致连接终止的协议错误；连接正常时返回 {@code null}。
     */
    HttpProtocolException failure();

    /**
     * 连接是否已经终止，之后的 frame 不再处理。
     */
    boolean isFailed();

    /** 返回本端最近发出的 GOAWAY 标识；没有发送过时返回 -1。 */
    long sentGoAwayId();

    /**
     * 在控制流发送 GOAWAY。服务端发送请求 stream ID，客户端发送 Push ID。
     * 后续发送的标识只能减小。
     */
    void sendGoaway(long id);

    /** 发送 GOAWAY。服务端使用当前最大的请求 stream ID，客户端使用最大的 Push ID。 */
    void sendGoaway();

    /** 客户端发送 MAX_PUSH_ID，允许服务端使用不超过指定值的 Push ID。 */
    void sendMaxPushId(long id);

    /** 在控制流上发送 CANCEL_PUSH，取消指定的推送。 */
    void cancelPush(long pushId);

    /**
     * 服务端分配一个 Push ID。
     * @throws HttpProtocolStateException 本端为客户端，或没有可用的推送额度
     */
    long allocatePushId();

    /**
     * 服务端打开承载指定推送的单向 stream。其管线已经安装 HTTP/3 编解码器，
     * 应用可以直接写入响应。
     */
    Future<QuicStreamChannel> openPushStream(long pushId);
}
