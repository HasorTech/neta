/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

public class PipelineContextAttributeTest extends AbstractStackTest {
    @Test
    public void protoContext_contextAttachment() throws Throwable {
        AtomicReference<String> contextValue = new AtomicReference<>();

        ProtoHandler<Integer, Integer> handler = new ProtoHandler<Integer, Integer>() {
            @Override
            public void onInit(String name, int poolSize, ProtoContext context) {
                context.context(String.class, "hello-context");
            }

            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                String val = context.context(String.class);
                contextValue.set(val);
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            }
        };

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", handler)                                              //
                .build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.receiveData(1);
        Thread.sleep(100);

        assert StringUtils.equals("hello-context", contextValue.get());

        channel.closeNow();
        neta.shutdown();
    }

    @Test
    public void protoContext_flashIsClearedBetweenMessages() throws Throwable {
        List<String> flashValues = Collections.synchronizedList(new ArrayList<>());

        ProtoHandler<Integer, Integer> handler = new ProtoHandler<Integer, Integer>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Integer> src, ProtoSndQueue<Integer> dst) {
                String existing = context.flash("testKey");
                flashValues.add(existing == null ? "null" : existing);
                context.flash("testKey", "was-set");
                dst.offerMessage(src.takeMessage(src.queueSize()));
                return ProtoStatus.Next;
            }
        };

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", handler)                                              //
                .build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.receiveData(1);
        Thread.sleep(100);
        channel.receiveData(2);
        Thread.sleep(100);

        // flash should be cleared between onMessage calls. each call should see null.
        assert flashValues.size() == 2;
        assert StringUtils.equals("null", flashValues.get(0));
        assert StringUtils.equals("null", flashValues.get(1));

        channel.closeNow();
        neta.shutdown();
    }
}
