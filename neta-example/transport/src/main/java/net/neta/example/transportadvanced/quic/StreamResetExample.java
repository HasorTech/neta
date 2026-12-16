/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.quic;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.*;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.QuicMessageByteBufDuplex;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * 客户端中止 A 的发送，服务端在接收方向获得流重置异常。B 继续收发。
 *
 * <pre>{@code
 * A -- "ab\n" --------> server
 * A -- RESET_STREAM --> receive error
 * B -- "ok\n" --------> echo
 * }</pre>
 */
public class StreamResetExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var errors = new LinkedBlockingQueue<QuicStreamResetException>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getError() instanceof QuicStreamResetException reset) {
                    errors.offer(reset);
                }
            });
            NetListen listener = startServer(server);
            QuicChannel connection = (QuicChannel) client.connectSync(listener.getLocalAddr(), initializer(), config(false));

            QuicStreamChannel a = connection.newBidiStreamSync();
            QuicStreamChannel b = connection.newBidiStreamSync();
            var received = new LinkedBlockingQueue<String>();
            a.subscribe(PlayLoad::isInbound, payload -> received.offer((String) payload.getData()));
            a.sendData("ab\n").get(5, TimeUnit.SECONDS);
            expect("ab", received.poll(5, TimeUnit.SECONDS));

            // 最终大小是本方向已发送的字节数，包含换行。
            a.sendReset(7, 3).get(5, TimeUnit.SECONDS);
            QuicStreamResetException reset = errors.poll(5, TimeUnit.SECONDS);
            System.out.println("[服务端接收异常] " + reset);
            if (reset == null || reset.getStreamId() != a.getStreamId() || reset.getErrorCode() != 7 || reset.getFinalSize() != 3) {
                throw new IOException("unexpected RESET_STREAM");
            }

            // 同一连接的另一条流仍可正常往返。
            var replies = new LinkedBlockingQueue<String>();
            b.subscribe(PlayLoad::isInbound, payload -> replies.offer((String) payload.getData()));
            b.sendData("ok\n").get(5, TimeUnit.SECONDS);
            expect("ok", replies.poll(5, TimeUnit.SECONDS));
        }
    }

    private static NetListen startServer(NetManager server) throws Exception {
        server.subscribe(PlayLoad::isInbound, payload -> {
            if (payload.getData() instanceof String line) {
                QuicStreamChannel stream = (QuicStreamChannel) payload.getSource();
                System.out.printf("[服务端] stream %d 收到 %s%n", stream.getStreamId(), line);
                stream.sendData(line + "\n");
            }
        });
        return server.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), config(true));
    }

    public static ProtoInitializer initializer() {
        return pip -> {
            if (pip.getChannel() instanceof QuicStreamChannel) {
                pip.addLast("payload", new QuicMessageByteBufDuplex());
                pip.addLastDecoder("lines", new LineBasedFrameHandler(128));
                pip.addLast("text", new StringDuplex(StandardCharsets.UTF_8));
            }
        };
    }

    private static void expect(String expected, String actual) throws IOException {
        System.out.println("[接收] " + actual);
        if (!StringUtils.equals(expected, actual)) {
            throw new IOException("expected " + expected + ", received " + actual);
        }
    }

    private static QuicSoConfig config(boolean server) throws Exception {
        QuicSoConfig config = QuicProvider.newConfig();
        SslConfig ssl = new SslConfig();
        ssl.setAppProtocol(new String[] { "neta-echo" });
        if (server) {
            config.setTicketPolicy(QuicTicketPolicy.REJECT);
            ssl.setAuthType(SslAuthKeyType.PEM);
            ssl.setPemCertChain("ssl/server.crt");
            ssl.setPemPrivate("ssl/server.pem");
        } else {
            KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
            trust.load(null, null);
            try (InputStream ca = ResourcesUtils.getResourceAsStream("ssl/ca.crt")) {
                trust.setCertificateEntry("ca", SslUtils.toX509Certificates(ca)[0]);
            }
            ssl.setKeyStore(trust);
        }
        config.setSslConfig(ssl);
        return config;
    }
}
