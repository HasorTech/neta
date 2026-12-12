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

/**
 * 一条 HTTP/3 stream 的消息状态：请求 stream，或者 push stream。
 * <p>
 * 一个 stream 的两个方向由同一条管线上的 {@link Http3ObjectDecoder} 和 {@link Http3ObjectEncoder}
 * 共享这个对象。例如解码响应时要知道本端发出的请求方法，才能判断响应是否允许带内容。
 * <p>
 * 入站消息的状态由解码器维护：请求头或最终响应头是否已经解出、trailer 是否已经到达、
 * 收到的内容长度是否与 Content-Length 一致。出站消息的状态由编码器维护。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3StreamState
 */
public final class Http3Stream {
    private final    long             streamId;
    private volatile Http3StreamState state = Http3StreamState.IDLE;

    // ---- 入站消息：对端发来的 ----
    /** 请求头，或者最终响应的头，已经解出。 */
    boolean headersReceived;
    /** 客户端方向：最终响应已经到达，之后的 HEADERS 是 trailer。 */
    boolean finalResponse;
    /** trailer 已经解出，之后不能再有 HEADERS 或 DATA。 */
    boolean trailersReceived;
    /** 消息的最后一个对象已经交给应用。 */
    boolean terminalReceived;
    /** CONNECT 的 2xx 响应之后，DATA 承载的是隧道数据。 */
    boolean tunnel;
    /** 对端声明的 Content-Length。 */
    long    contentLength = -1;
    /** 已经收到的 DATA 字节数。 */
    long    received;
    /** 消息按照定义带有内容，收到的字节数必须等于 Content-Length。 */
    boolean lengthApplies;

    // ---- 这条 stream 上的请求：收到的，或者本端发出的 ----
    private String  requestMethod   = "";
    private boolean extendedConnect = false;

    // ---- 出站消息：本端发出的 ----
    boolean sentHeaders;
    boolean sentFinal;
    boolean sentTrailers;
    /** 发送方向已经结束：FIN、RESET，或者对端要求停止发送。 */
    boolean sendClosed;
    /** 本端声明的 Content-Length；消息按照定义不带内容时为 -1。 */
    long    outContentLength = -1;
    /** 本端已经发出的内容字节数。 */
    long    sentBody;
    /** start line 已经收到，正在等待它的 headers。 */
    boolean startLinePending;
    String  pendingMethod;
    boolean pendingMethodSensitive;
    String  pendingUri;
    boolean pendingUriSensitive;
    String  pendingScheme;
    boolean pendingSchemeSensitive;
    String  pendingStatus;
    boolean pendingStatusSensitive;

    public Http3Stream(long streamId) {
        this.streamId = streamId;
    }

    public long streamId() {
        return this.streamId;
    }

    public Http3StreamState state() {
        return this.state;
    }

    public void state(Http3StreamState state) {
        this.state = state;
    }

    public boolean headersReceived() {
        return this.headersReceived;
    }

    public boolean trailersReceived() {
        return this.trailersReceived;
    }

    /** 记录这条 stream 上的请求：服务端收到的请求，或者客户端发出的请求。 */
    void request(String method, boolean extendedConnect) {
        this.requestMethod = method == null ? "" : method;
        this.extendedConnect = extendedConnect;
    }

    boolean isRequestMethod(String method) {
        return this.requestMethod.equalsIgnoreCase(method);
    }

    /** 这条 stream 上的请求是 extended CONNECT（RFC 8441）。 */
    boolean isExtendedConnect() {
        return this.extendedConnect;
    }

    /** 响应按照定义不允许带内容：HEAD 请求，或者 204、304。 */
    boolean isResponseContentForbidden(int status) {
        return this.isRequestMethod("HEAD") || status == 204 || status == 304;
    }

    @Override
    public String toString() {
        return "Http3Stream{id=" + this.streamId + ", state=" + this.state + '}';
    }
}
