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
import java.util.Objects;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslContext;

/**
 * 装配 QUIC 父连接的 HTTP/3 上下文，管理控制流、QPACK 流和推送流。
 * 可以作为普通 {@link ProtoInitializer} 传给 bind、connect 或 ALPN 路由。
 */
public final class Http3ConnectionHandler implements ProtoInitializer, ProtoDuplex<Object, Object, Object, Object> {
    private final Http3Settings    settings;
    private final ProtoInitializer requestPipeline;
    private final ProtoInitializer application;

    /**
     * 使用调用方提供的完整请求流管线。每条请求流独立执行该初始化器，
     * 编解码器的位置和组合由调用方决定。
     * @param settings 本端的 SETTINGS，为 null 时按 QUIC 连接角色选取默认值
     * @param requestPipeline 请求流的完整管线，包括传输适配和 HTTP/3 编解码器
     */
    public Http3ConnectionHandler(Http3Settings settings, ProtoInitializer requestPipeline) {
        this(settings, Objects.requireNonNull(requestPipeline, "requestPipeline"), null);
    }

    /**
     * 为请求流装配标准编解码器，并在它们之后执行应用初始化器。
     * 推送流也使用标准编解码器和这个应用初始化器。
     */
    public static Http3ConnectionHandler withDefaults(Http3Settings settings, ProtoInitializer application) {
        return new Http3ConnectionHandler(settings, null, Objects.requireNonNull(application, "application"));
    }

    private Http3ConnectionHandler(Http3Settings settings, ProtoInitializer requestPipeline, ProtoInitializer application) {
        this.settings = settings != null ? new Http3Settings(settings) : null;
        this.requestPipeline = requestPipeline;
        this.application = application;
    }

    @Override
    public void config(ProtoBuildContext context) {
        if (context.getChannel() instanceof QuicChannel) {
            context.addLast("h3", this);
        }
    }

    @Override
    public void onActive(ProtoContext context) {
        if (!(context.getChannel() instanceof QuicChannel quic)) {
            return;
        }
        SslContext ssl = quic.getSslContext();
        if (ssl != null && !StringUtils.equals("h3", ssl.getApplicationProtocol())) {
            return;
        }

        // Register only the active ALPN branch before opening any HTTP/3 streams.
        boolean serverMode = quic.isServer();
        Http3Settings localSettings = this.settings != null ? this.settings : Http3Settings.defaultLocalSettings(serverMode);
        Http3ContextImpl connection = new Http3ContextImpl(serverMode, localSettings, quic, (stream, pushId) -> {
            this.configurePush(stream, localSettings, pushId);
        });
        context.rootContext(Http3Context.class, connection);
        quic.setStreamInitializer(stream -> this.configureStream(stream, connection, localSettings));
        connection.start();
    }

    private void configureStream(ProtoBuildContext context, Http3ContextImpl connection, Http3Settings localSettings) {
        QuicStreamChannel stream = (QuicStreamChannel) context.getChannel();
        if (!stream.isUni()) {
            context.rootContext(Http3Context.class, connection);
            if (this.requestPipeline != null) {
                this.requestPipeline.config(context);
            } else {
                this.addCodecs(context, localSettings, -1);
                this.application.config(context);
            }
            return;
        }

        // Local critical and push streams select their pipelines when they are opened.
        boolean local = (stream.getStreamId() & 0x01) == (connection.isServer() ? 0x01 : 0x00);
        if (!local) {
            this.addCodecs(context, localSettings, -1);
            if (connection.isClient() && this.application != null) {
                // Only push streams produce HTTP messages for the client application.
                this.application.config(context);
            }
        }
    }

    private void configurePush(ProtoBuildContext context, Http3Settings localSettings, long pushId) {
        this.addCodecs(context, localSettings, pushId);
        if (this.application != null) {
            this.application.config(context);
        }
    }

    private void addCodecs(ProtoBuildContext context, Http3Settings localSettings, long pushId) {
        boolean serverMode = context.getChannel().isServer();
        Http3ObjectDuplex objects = new Http3ObjectDuplex(serverMode, localSettings);
        if (pushId >= 0) {
            objects.pushStream(pushId);
        }

        context.addLast(new QuicMessageByteBufDuplex());
        context.addLast("h3-frame", new Http3FrameDuplex(serverMode, localSettings));
        context.addLast("h3-object", objects);
    }

    //

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<Object> rcvUp, ProtoSndQueue<Object> rcvDown, ProtoRcvQueue<Object> sndUp, ProtoSndQueue<Object> sndDown) throws Throwable {
        boolean forwarded = isRcv ? rcvDown.offerMessage(rcvUp) : sndDown.offerMessage(sndUp);
        return forwarded ? ProtoStatus.Next : ProtoStatus.Stop;
    }

    @Override
    public void onClose(ProtoContext context) {
        if (context.getChannel() instanceof QuicChannel && context.rootContext(Http3Context.class) instanceof Http3ContextImpl connection) {
            connection.shutdown();
        }
    }
}
