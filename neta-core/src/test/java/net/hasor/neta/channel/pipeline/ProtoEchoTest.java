/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayDeque;
import java.util.Queue;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.frames.TypeFrame;
import net.hasor.neta.channel.frames.TypeRequest;
import net.hasor.neta.channel.frames.TypeResponse;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class ProtoEchoTest {
    /**
     * Decoding the message: String -> TypeFrame
     */
    private static ProtoStatus doDecoder1(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<TypeFrame> dst) {
        String line;
        do {
            line = src.takeMessage();
            if (line != null) {
                dst.offerMessage(new TypeFrame("TypeFrame", line));
            }
        } while (line != null && dst.hasSlot());

        return ProtoStatus.Next;
    }

    /**
     * encoded message: TypeFrame -> String
     */
    private static ProtoStatus doEncoder1(ProtoContext context, ProtoRcvQueue<TypeFrame> src, ProtoSndQueue<String> dst) {
        do {
            TypeFrame message = src.takeMessage();
            if (message != null) {
                String header = message.getHeader() + ">TypeFrame ";
                dst.offerMessage(header + message.getMessage());
            }
        } while (src.hasMore());

        return ProtoStatus.Next;
    }

    /**
     * Decoding the message: TypeFrame -> TypeRequest
     */
    private static ProtoStatus doDecoder2(ProtoContext context, ProtoRcvQueue<TypeFrame> src, ProtoSndQueue<TypeRequest> dst) {
        TypeFrame frame;
        do {
            frame = src.takeMessage();
            if (frame != null) {
                String header = frame.getHeader() + ">TypeRequest";
                dst.offerMessage(new TypeRequest(header, frame.getMessage()));
            }
        } while (frame != null && dst.hasSlot());

        return ProtoStatus.Next;
    }

    /**
     * encoded message: TypeResponse -> TypeFrame
     */
    private static ProtoStatus doEncoder2(ProtoContext context, ProtoRcvQueue<TypeResponse> src, ProtoSndQueue<TypeFrame> dst) {
        TypeResponse response;
        do {
            response = src.takeMessage();
            if (response != null) {
                String header = response.getHeader() + ">TypeResponse";
                dst.offerMessage(new TypeFrame(header, response.getMessage()));
            }
        } while (response != null && dst.hasSlot());

        return ProtoStatus.Next;
    }

    @Test
    public void embeddedEcho() throws Throwable {
        //  Data        Frame        Req/Res
        // String -> TypeFrame -> TypeRequest
        // String <- TypeFrame <- TypeResponse
        ProtoConfig protoConf = new ProtoConfig();
        ProtoInitializer initializer = ctx -> ctx //
                .nextDuplex("TypeFrame", protoConf, ProtoEchoTest::doDecoder1, ProtoEchoTest::doEncoder1)
                // TypeFrame -> TypeRequest and TypeResponse -> TypeFrame
                .nextDuplex("TypeRequest/Response", protoConf, ProtoEchoTest::doDecoder2, ProtoEchoTest::doEncoder2);

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        Queue<TypeRequest> in = new ArrayDeque<>();
        Queue<String> out = new ArrayDeque<>();
        channel.subscribe(d -> {
            if (d.isInbound()) {
                in.offer((TypeRequest) d.getData());
            } else {
                out.offer((String) d.getData());
            }
        });

        channel.receiveData("hello");
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        TypeRequest request = in.poll();
        assert StringUtils.equals(request.getHeader(), "TypeFrame>TypeRequest");
        assert StringUtils.equals(request.getMessage(), "hello");

        channel.sendData(new TypeResponse(request.getHeader(), "echo hello")).get(3, java.util.concurrent.TimeUnit.SECONDS);
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        String response = out.poll();
        assert StringUtils.equals(response, "TypeFrame>TypeRequest>TypeResponse>TypeFrame echo hello");
    }
}
