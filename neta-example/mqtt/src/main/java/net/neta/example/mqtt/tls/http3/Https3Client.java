/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.mqtt.tls.http3;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.KeyStore;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicProvider;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.net.mqtt.MqttDuplex;
import net.hasor.neta.codec.net.mqtt.MqttQoS;
import net.hasor.neta.codec.net.mqtt.MqttVersion;
import net.hasor.neta.codec.net.mqtt.message.MqttPubAckMessage;
import net.hasor.neta.codec.net.mqtt.message.MqttPublishMessage;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * 本例约定用 HTTP/3 POST /mqtt 的正文传 PUBLISH，用 200 响应的正文传 PUBACK。
 *
 * <pre>{@code
 * QUIC (TLS 1.3) <-> HTTP/3 <-> POST /mqtt <-> MqttDuplex
 * client -> PUBLISH(7) -> server -> PUBACK(7) -> client
 * }</pre>
 */
public class Https3Client {
    public static void main(String[] args) throws Exception {
        var address = new InetSocketAddress("127.0.0.1", 12886);
        var soConfig = QuicProvider.newConfig();
        soConfig.setSslConfig(createSslConfig());

        //
        ProtoInitializer initializer = HttpBoot.client().http3().onHttp(ctx -> {
            ctx.nextDuplex("aggregate", new HttpClientDuplexAggregator(65_536))//
                    .nextDuplex("body", Https3Client::readBody, Https3Client::writeBody)//
                    .nextDuplex("mqtt", new MqttDuplex(MqttVersion.MQTT_5));
        }).build();

        //
        try (NetManager neta = new NetManager()) {
            var replies = new ArrayBlockingQueue<String>(1);
            neta.subscribe(data -> {
                return data.isInbound() && data.getSource() instanceof QuicStreamChannel stream && stream.isBidi();
            }, p -> {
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
            var connection = (QuicChannel) neta.connectSync(address, initializer, soConfig);
            var channel = connection.newBidiStreamSync();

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
            var message = new DefaultFullHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.POST, "/mqtt", body.retain());
            message.scheme("https");
            message.setHeader(HttpHeaderNames.HOST, "localhost:" + address.getPort());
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
        tls.setAppProtocol(new String[] { "h3" });
        return tls;
    }
}
