/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.sctp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import com.sun.nio.sctp.MessageInfo;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.sctp.SctpMessage;
import net.hasor.neta.channel.transport.sctp.SctpProvider;

/**
 * 直接发送 SCTP 消息。接收端从 MessageInfo 读取流号、PPID 和正文长度。
 *
 * <pre>{@code
 * stream=1, PPID=100, hello -> SCTP -> stream=1, PPID=100, bytes=5
 * }</pre>
 */
public class SctpMessageExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var config = SctpProvider.newConfig();
            var inbox = new LinkedBlockingQueue<String>();
            server.subscribe(PlayLoad::isInbound, payload -> {
                SctpMessage message = (SctpMessage) payload.getData();
                try {
                    ByteBuf data = message.content();
                    String text = data.readString(data.readableBytes(), StandardCharsets.US_ASCII);
                    MessageInfo info = message.getInfo();
                    System.out.printf("stream=%d PPID=%d bytes=%d data=%s%n", info.streamNumber(), info.payloadProtocolID(), info.bytes(), text);
                    inbox.offer(info.streamNumber() + "/" + info.payloadProtocolID() + "/" + text);
                } finally {
                    message.release();
                }
            });
            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, config);
            NetChannel channel = client.connectSync(listener.getLocalAddr(), pip -> {
            }, config);

            MessageInfo info = MessageInfo.createOutgoing(null, 1).payloadProtocolID(100);
            ByteBuf body = ByteBuf.wrap("hello".getBytes(StandardCharsets.US_ASCII));
            channel.sendData(SctpMessage.of(info, body)).get(5, TimeUnit.SECONDS);
            if (!StringUtils.equals("1/100/hello", inbox.poll(5, TimeUnit.SECONDS))) {
                throw new IOException("SCTP 消息头或正文不符");
            }
        }
    }
}
