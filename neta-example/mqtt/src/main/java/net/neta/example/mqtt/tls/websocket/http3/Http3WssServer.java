/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.websocket.http3;
import java.net.InetSocketAddress;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicTicketPolicy;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.h3.Http3ConnectionHandler;
import net.hasor.neta.codec.http.websocket.*;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.message.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import static java.nio.charset.StandardCharsets.UTF_8;

/** 在 WebSocket 分支中接收 MQTT 报文，并在同一条流上回复。 */
public class Http3WssServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12889);
        var soConfig = QuicProvider.newConfig();
        soConfig.setTicketPolicy(QuicTicketPolicy.REJECT);
        soConfig.setSslConfig(createSslConfig());

        //
        ProtoInitializer initializer = Http3ConnectionHandler.withDefaults(null, ctx -> {
            if (!(ctx.getChannel() instanceof QuicStreamChannel stream) || !stream.isBidi()) {
                return;
            }

            // 扩展 CONNECT 成功后，同一条请求流切换到 WebSocket 分支。
            ctx.<HttpObject, HttpObject>nextRouteAsStatic("websocket-route", "http", routes -> {
                routes.branch("http", http -> {
                    var connect = new WebSocketServerUpgradeRouteDuplex(//
                            routes.control(), WebSocketVersion.V13, "ws", Http3WssServer::acceptMqtt);
                    http.nextDuplex("connect", connect);
                }).branch("ws", ws -> {
                    ws.nextDuplex("frame", new WebSocketFrameDuplex(WebSocketVersion.V13))//
                            .nextDuplex("message", new WebSocketMessageDuplex())//
                            .nextDuplex("binary", new WebSocketMessageByteBufDuplex())//
                            .nextDuplex("mqtt", new MqttDuplex())//
                            .nextDecoder("reply", Http3WssServer::reply);
                });
            });
        });

        //
        try (NetManager neta = new NetManager()) {
            var listener = neta.bind(address, initializer, soConfig);
            System.out.println("[服务端] 监听 " + listener.getLocalAddr() + "，按回车停止");
            System.in.read();
        }
    }

    // 从当前 WebSocket 分支回复，保持原来的连接或请求流。
    private static ProtoStatus reply(ProtoContext ctx, ProtoRcvQueue<MqttMessage> source, ProtoSndQueue<Object> target) throws Throwable {
        while (source.hasMore()) {
            var message = source.takeMessage();
            try {
                if (message instanceof MqttConnectMessage connect) {
                    System.out.println("[服务端] 收到 CONNECT " + connect.getVersion() + " clientId=" + connect.getClientId());
                    var ack = new MqttConnAckMessage();
                    System.out.println("[服务端] 发送 CONNACK " + ack.getReasonCode());
                    ctx.sendData(ack);
                } else if (message instanceof MqttPublishMessage publish) {
                    String value = new String(publish.getPayload().asByteArray(), UTF_8);
                    System.out.println("[服务端] 收到 PUBLISH " + publish.getPacketId() + " " + publish.getTopic() + "=" + value);
                    var ack = new MqttPubAckMessage();
                    ack.setPacketId(publish.getPacketId());
                    System.out.println("[服务端] 发送 PUBACK " + ack.getPacketId() + " " + ack.getReasonCode());
                    ctx.sendData(ack);
                } else if (message instanceof MqttDisconnectMessage) {
                    System.out.println("[服务端] 收到 DISCONNECT");
                    ctx.fireEventSnd(WebSocketCloseEvent.class, new WebSocketCloseEvent(1000, null));
                }
            } finally {
                message.release();
            }
        }
        return ProtoStatus.Next;
    }

    private static void acceptMqtt(ProtoContext ctx, WebSocketHandshakeRequest request, WebSocketHandshakeCallback reply) {
        // 示例客户端只提供一个子协议。
        if (!StringUtils.equals("/mqtt", request.requestPath()) || !StringUtils.equals("mqtt", request.requestedProtocols())) {
            reply.reject();
            return;
        }

        var headers = new DefaultHttpHeaders();
        try {
            headers.setHeader(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "mqtt");
            reply.accept(headers);
        } finally {
            headers.release();
        }
    }

    private static SslConfig createSslConfig() {
        var tls = new SslConfig();
        tls.setAuthType(SslAuthKeyType.PEM);
        tls.setPemCertChain("ssl/server.crt");
        tls.setPemPrivate("ssl/server.pem");
        tls.setAppProtocol(new String[] { "h3" });
        return tls;
    }
}
