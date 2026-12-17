/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.http2;
import java.io.IOException;
import java.net.InetSocketAddress;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.MqttMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttPubAckMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import static java.nio.charset.StandardCharsets.UTF_8;

/** 接收温度消息，使用收到的报文 ID 回复 PUBACK。 */
public class Https2Server {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12885);
        var soConfig = TcpProvider.newConfig();
        var tls = createSslConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("tls", new SslDuplex(tls))//
                    .nextInitializer(HttpBoot.server()//
                            .http2()//
                            .onHttp(stream -> {
                                stream.nextDuplex("aggregate", new HttpServerDuplexAggregator(65_536))//
                                        .nextDuplex("body", Https2Server::readBody, Https2Server::writeBody)//
                                        .nextDuplex("mqtt", new MqttDuplex(MqttVersion.MQTT_5))//
                                        .nextDecoder("reply", Https2Server::reply);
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

    // 从当前请求流回复，其他流可以同时传递各自的 MQTT 报文。
    private static ProtoStatus reply(ProtoContext ctx, ProtoRcvQueue<MqttMessage> source, ProtoSndQueue<Object> target) throws IOException {
        while (source.hasMore()) {
            var message = source.takeMessage();
            try {
                if (!(message instanceof MqttPublishMessage publish)) {
                    throw new IOException("需要 MQTT PUBLISH");
                }

                String value = new String(publish.getPayload().asByteArray(), UTF_8);
                System.out.println("[服务端] 收到 PUBLISH " + publish.getPacketId() + " " + publish.getTopic() + "=" + value);
                var ack = new MqttPubAckMessage();
                ack.setPacketId(publish.getPacketId());
                System.out.println("[服务端] 发送 PUBACK " + ack.getPacketId() + " " + ack.getReasonCode());
                ctx.sendData(ack);
            } finally {
                message.release();
            }
        }
        return ProtoStatus.Next;
    }

    private static ProtoStatus readBody(ProtoContext ctx, ProtoRcvQueue<HttpObject> source, ProtoSndQueue<ByteBuf> target) throws IOException {
        while (source.hasMore() && target.hasSlot()) {
            if (!(source.peekMessage() instanceof FullHttpRequest message) //
                    || !HttpMethod.POST.equals(message.method()) || !StringUtils.equals("/mqtt", message.uri())) {
                throw new IOException("需要 POST /mqtt");
            }
            var body = message.content().retain();
            if (!target.offerMessage(body)) {
                body.release();
                break;
            }
            source.takeMessage().release();
        }
        return ProtoStatus.Next;
    }

    // 将 PUBACK 的编码结果放进 200 响应的正文。
    private static ProtoStatus writeBody(ProtoContext ctx, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<HttpObject> target) {
        while (source.hasMore() && target.hasSlot()) {
            var body = source.peekMessage();
            var message = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, body.retain());
            message.streamId(Long.parseLong(PartitionKey.findKey(ctx).getKey()));
            message.setHeader(HttpHeaderNames.CONTENT_TYPE, "application/octet-stream");
            message.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.readableBytes()));
            if (!target.offerMessage(message)) {
                message.release();
                break;
            }
            source.takeMessage().release();
        }
        return ProtoStatus.Next;
    }

    private static SslConfig createSslConfig() {
        var tls = new SslConfig();
        tls.setAuthType(SslAuthKeyType.PEM);
        tls.setPemCertChain("ssl/server.crt");
        tls.setPemPrivate("ssl/server.pem");
        tls.setAppProtocol(new String[] { "h2" });
        return tls;
    }
}
