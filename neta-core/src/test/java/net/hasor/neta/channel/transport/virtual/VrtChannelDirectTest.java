/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.virtual;
import java.util.ArrayList;
import java.util.List;
import net.hasor.cobble.ObjectUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;

/**
 * Tests for the direct-drive test API on {@link VrtChannel}:
 * {@code receiveDataAndReturning} and {@code sendDataAndReturning}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-08-07
 */
public class VrtChannelDirectTest {

    @Test
    public void receiveDataAndReturning_echo() throws Throwable {
        ProtoInitializer proto = ProtoHelper.typed(String.class, String.class).nextDecoder(new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<String> dst) {
                while (src.hasMore()) {
                    dst.offerMessage("Echo " + src.takeMessage());
                }
                return ProtoStatus.Next;
            }
        }).build();

        NetManager neta = new NetManager();

        try {
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), proto, VrtSoConfig.asDefault());

            // a subscription must NOT observe data produced by the direct entry point
            List<Object> subRcv = new ArrayList<>();
            channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> subRcv.add(data.getData()));

            Object[] out = channel.receiveDataAndReturning("Hello Direct");
            assert out.length == 1;
            assert ObjectUtils.equals("Echo Hello Direct", out[0]);
            assert subRcv.isEmpty();
        } finally {
            neta.shutdown();
        }
    }

    @Test
    public void receiveDataAndReturning_noOutput() throws Throwable {
        ProtoInitializer proto = ProtoHelper.typed(String.class, String.class).nextDecoder(new ProtoHandler<String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<String> src, ProtoSndQueue<String> dst) {
                while (src.hasMore()) {
                    src.takeMessage();
                }
                return ProtoStatus.Stop;
            }
        }).build();
        NetManager neta = new NetManager();

        try {
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), proto, VrtSoConfig.asDefault());
            Object[] out = channel.receiveDataAndReturning("pass");
            assert out != null;
            assert out.length == 0;
        } finally {
            neta.shutdown();
        }
    }

    @Test
    public void sendDataAndReturning_passthrough() throws Throwable {
        ProtoInitializer proto = ProtoHelper.typed(String.class, String.class).build();
        NetManager neta = new NetManager();

        try {
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(3), proto, VrtSoConfig.asDefault());

            List<Object> subRcv = new ArrayList<>();
            channel.subscribe(PlayLoad::isOutbound, SubscribeMode.SYNC, data -> subRcv.add(data.getData()));

            Object[] out = channel.sendDataAndReturning("Hello Send");
            assert out.length == 1;
            assert ObjectUtils.equals("Hello Send", out[0]);
            assert subRcv.isEmpty();
        } finally {
            neta.shutdown();
        }
    }

    @Test
    public void sendDataAndReturning_duplex() throws Throwable {
        ProtoInitializer proto = ProtoHelper.typed(String.class, String.class).nextDuplex(new net.hasor.neta.channel.ProtoDuplex<String, String, String, String>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, boolean isRcv, //
                    ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown,//
                    ProtoRcvQueue<String> sndUp, ProtoSndQueue<String> sndDown) {
                if (!isRcv) {
                    while (sndUp.hasMore()) {
                        sndDown.offerMessage("Encoded " + sndUp.takeMessage());
                    }
                }
                return ProtoStatus.Next;
            }
        }).build();

        NetManager neta = new NetManager();

        try {
            VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(4), proto, VrtSoConfig.asDefault());
            Object[] out = channel.sendDataAndReturning("Payload");
            assert out.length == 1;
            assert ObjectUtils.equals("Encoded Payload", out[0]);
        } finally {
            neta.shutdown();
        }
    }
}
