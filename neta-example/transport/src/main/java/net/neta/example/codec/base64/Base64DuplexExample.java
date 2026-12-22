/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.codec.base64;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.base64.Base64Duplex;
import static java.nio.charset.StandardCharsets.US_ASCII;

/**
 * 同一连接上每行是独立的 Base64 数据。用 {@link ByteBuf#last(ByteBuf)} 标记行尾，解码后再编码回显。
 *
 * <pre>{@code
 * YQ==\n   -> line -> Base64Duplex -> a
 * YQ==     <---------- Base64Duplex <- a
 * }</pre>
 */
public class Base64DuplexExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); Socket peer = new Socket()) {
            var listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), initializer(), TcpProvider.newConfig());
            peer.connect(listener.getLocalAddr(), 5000);
            peer.setSoTimeout(5000);

            peer.getOutputStream().write("YQ==\nYmM=\n".getBytes(US_ASCII));
            String reply = new String(peer.getInputStream().readNBytes(8), US_ASCII);
            if (!StringUtils.equals(reply, "YQ==YmM=")) {
                throw new IOException(reply);
            }
            System.out.println(reply);
        }
    }

    public static ProtoInitializer initializer() {
        ProtoHandler<ByteBuf, ByteBuf> markEnd = (context, source, target) -> {
            while (source.hasMore() && target.hasSlot()) {
                target.offerMessage(ByteBuf.last(source.takeMessage()));
            }
            return ProtoStatus.Next;
        };
        return ctx -> ctx.nextDecoder("lines", new LineBasedFrameHandler(128))//
                .nextDecoder("end", markEnd)//
                .nextDuplex("base64", new Base64Duplex())//
                .nextDecoder("reply", (context, source, target) -> {
                    while (source.hasMore()) {
                        ByteBuf data = source.takeMessage();
                        System.out.println(data.getString(0, data.readableBytes(), US_ASCII));
                        context.sendData(data);
                    }
                    return ProtoStatus.Next;
                });
    }
}
