/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.routing;
import java.net.InetSocketAddress;
import java.net.Socket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ProtoBranchReplyTest {
    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2 })
    void controlReplyStartsAtSenderAndSkipsLaterCodecs(int depth) throws Exception {
        ProtoInitializer pipeline = ctx -> {
            ProtoDuplex<ByteBuf, Object, Integer, ByteBuf> control = (context, receive, input, decoded, output, encoded) -> {
                if (receive) {
                    while (input.hasMore()) {
                        try (ByteBuf request = input.takeMessage()) {
                            context.sendData(request.readUInt8() + 1);
                        }
                    }
                } else {
                    while (output.hasMore()) {
                        encoded.offerMessage(ByteBuf.wrap(new byte[] { output.takeMessage().byteValue() }));
                    }
                }
                return ProtoStatus.Next;
            };
            ctx.addLast("control", control);
            ctx.addLastEncoder("application", (ProtoHandler<Integer, Integer>) (context, source, target) -> {
                while (source.hasMore()) {
                    target.offerMessage(source.takeMessage() + 10);
                }
                return ProtoStatus.Next;
            });
        };
        for (int i = 0; i < depth; i++) {
            ProtoInitializer child = pipeline;
            pipeline = ctx -> ctx.<ByteBuf, ByteBuf>nextRouteAsStatic("route", "one", routes -> routes.branchByInitializer("one", child));
        }

        try (NetManager neta = new NetManager(); Socket client = new Socket()) {
            var listen = neta.bind(new InetSocketAddress("127.0.0.1", 0), pipeline, TcpProvider.newConfig());
            client.connect(listen.getLocalAddr(), 5000);
            client.setSoTimeout(5000);
            client.getOutputStream().write(41);
            assertEquals(42, client.getInputStream().read());
        }
    }
}
