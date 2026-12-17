/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.http2;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.MqttPubAckMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import net.hasor.neta.codec.ssl.SslUtils;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 本例约定用 HTTP/2 POST /mqtt 的正文传 PUBLISH，用 200 响应的正文传 PUBACK。
 *
 * <pre>{@code
 * TCP + TLS <-> HTTP/2 <-> POST /mqtt <-> MqttDuplex
 * client -> PUBLISH(7) -> server -> PUBACK(7) -> client
 * }</pre>
 */
public class Https2Client {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12885);
        var soConfig = TcpProvider.newConfig();
        var tls = createSslConfig();

        //
        ProtoInitializer initializer = ctx -> {
            ctx.nextDuplex("tls", new SslDuplex(tls))//
                    .nextInitializer(HttpObject.class, HttpObject.class, HttpBoot.client()//
                            .http2()//
                            .onHttp(stream -> {
                                stream.nextDuplex("aggregate", new HttpClientDuplexAggregator(65_536));
                            }).build())//
                    // 出站先把 MQTT 报文封装为带流 ID 的请求，HTTP/2 再按流 ID 选路。
                    .nextDuplex("body", Https2Client::readBody, Https2Client::writeBody)//
                    .nextDuplex("mqtt", new MqttDuplex(MqttVersion.MQTT_5));
        };

        //
        try (NetManager neta = new NetManager()) {
            var replies = new ArrayBlockingQueue<String>(1);
            neta.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, p -> {
                if (!p.isSuccess()) {
                    System.err.println(p.getError());
                } else if (p.getData() instanceof MqttPubAckMessage ack) {
                    try {
                        replies.add("PUBACK " + ack.getPacketId() + " " + ack.getReasonCode());
                    } finally {
                        ack.release();
                    }
                }
            });

            //
            var channel = neta.connectSync(address, initializer, soConfig);
            HttpBoot.whenProtocolReady(channel).get(5, TimeUnit.SECONDS);

            var publish = new MqttPublishMessage(MqttQoS.AT_LEAST_ONCE);
            publish.setTopic("room/temperature");
            publish.setPacketId(7);
            String value = "23°C";
            publish.setPayload(ByteBuf.wrap(value.getBytes(UTF_8)));
            System.out.println("[客户端] 发送 PUBLISH " + publish.getPacketId() + " " + publish.getTopic() + "=" + value);
            channel.sendData(publish);

            String result = replies.poll(5, TimeUnit.SECONDS);
            if (!StringUtils.equals("PUBACK 7 SUCCESS", result)) {
                throw new IOException("收到意外结果 " + result);
            }
            System.out.println("[客户端] 收到 " + result);
            channel.close().get(5, TimeUnit.SECONDS);
        }
    }

    private static ProtoStatus readBody(ProtoContext ctx, ProtoRcvQueue<HttpObject> source, ProtoSndQueue<ByteBuf> target) throws IOException {
        while (source.hasMore() && target.hasSlot()) {
            if (!(source.peekMessage() instanceof FullHttpResponse message) || message.status().code() != 200) {
                throw new IOException("需要 HTTP 200 响应");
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

    // 将 PUBLISH 的编码结果放进 POST /mqtt 的正文。
    private static ProtoStatus writeBody(ProtoContext ctx, ProtoRcvQueue<ByteBuf> source, ProtoSndQueue<HttpObject> target) {
        while (source.hasMore() && target.hasSlot()) {
            var body = source.peekMessage();
            var address = (InetSocketAddress) ctx.getChannel().getRemoteAddr();
            var message = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.POST, "/mqtt", body.retain());
            message.scheme("https");
            message.setHeader(HttpHeaderNames.HOST, "localhost:" + address.getPort());
            message.streamId(1); // 本例只发一个请求，使用第一条流。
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

    private static SslConfig createSslConfig() throws Exception {
        var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (var cert = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
            trust.setCertificateEntry("demo-ca", SslUtils.toX509Certificates(cert)[0]);
        }

        var tls = new SslConfig();
        tls.setKeyStore(trust);
        tls.setPeerHost("localhost");
        tls.setSniHostName("localhost");
        tls.setEndpointAlgorithm("HTTPS");
        tls.setAppProtocol(new String[] { "h2" });
        return tls;
    }
}
