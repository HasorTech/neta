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

/**
 * 一次服务端推送被取消，对应 RFC 9114 第 7.2.3 节的 CANCEL_PUSH frame。
 * <p>
 * 服务端发出它表示不会兑现之前的承诺，客户端发出它表示不希望收到某个推送。
 * 编解码器在 control stream 的管线上把它交给下游的应用；{@link #streamId()} 是承载它的 control stream。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 */
public class Http3CancelPushEvent extends AbstractHttpEvent {
    private final long pushId;

    /**
     * 创建一个取消推送的事件。
     * @param controlStreamId 承载 CANCEL_PUSH 的 control stream ID
     * @param pushId 被取消的 Push ID
     */
    public Http3CancelPushEvent(long controlStreamId, long pushId) {
        this.streamId(controlStreamId);
        this.pushId = pushId;
    }

    /**
     * 返回被取消的 Push ID。
     */
    public long pushId() {
        return this.pushId;
    }

    @Override
    public String toString() {
        return "Http3CancelPushEvent{streamId=" + this.streamId() + ", pushId=" + this.pushId + '}';
    }
}
