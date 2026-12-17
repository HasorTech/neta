/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.websocket.http1;
import java.net.InetSocketAddress;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpBoot;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.neta.codec.http.websocket.WebSocketCloseEvent;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeCallback;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeRequest;
import net.hasor.neta.codec.http.websocket.WebSocketMessageByteBufDuplex;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.message.*;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import static java.nio.charset.StandardCharsets.UTF_8;

/** 在 WebSocket 分支中接收 MQTT 报文，并在同一条流上回复。 */
public class Http1WssServer {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12887);
        var soConfig = TcpProvider.newConfig();
        var tls = createSslConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("tls", new SslDuplex(tls))//
                    .nextInitializer(HttpBoot.server()//
                            .http1()//
                            .webSocket(ws -> {
                                ws.messageMode(true)//
                                        .handshakeAuthorizer(Http1WssServer::acceptMqtt);
                            }).onWebSocket(socket -> {
                                socket.nextDuplex("binary", new WebSocketMessageByteBufDuplex())//
                                        .nextDuplex("mqtt", new MqttDuplex())//
                                        .nextDecoder("reply", Http1WssServer::reply);
                            }).build());
        };

        //
        try (NetManager neta = new NetManager()) {
            // 收到对端 EOF 后，释放这条连接，监听端口继续接收新连接。
            neta.subscribeEvent(p -> {
                return p.getEvent().getEventType() == SoInputCloseEvent.class;
            }, p -> {
                p.getSource().close();
            });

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
        tls.setAppProtocol(new String[] { "http/1.1" });
        return tls;
    }
}
