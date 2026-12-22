/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.List;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class ProtoSndTest extends AbstractStackTest {
    @ParameterizedTest
    @EnumSource(value = ProtoStatus.class, names = { "Next", "Stop" })
    public void receiveOutputStartsAtItsQueuedEncoder(ProtoStatus receiveStatus) throws Throwable {
        List<String> sendCalls = new ArrayList<>();
        NetManager manager = new NetManager();
        try {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), stack -> {
                stack.addLastEncoder("wire", (ProtoHandler<String, String>) (ctx, src, dst) -> {
                    sendCalls.add("wire");
                    dst.offerMessage("encoded " + src.takeMessage());
                    return ProtoStatus.Next;
                });
                stack.addLast("reply", new ProtoDuplex<String, String, String, String>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, boolean isRcv, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown, ProtoRcvQueue<String> sndUp, ProtoSndQueue<String> sndDown) {
                        if (isRcv) {
                            sndDown.offerMessage("reply to " + rcvUp.takeMessage());
                        } else {
                            sendCalls.add("reply");
                        }
                        return ProtoStatus.Next;
                    }
                });
                stack.addLast("application", new ProtoDuplex<String, String, String, String>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext ctx, boolean isRcv, ProtoRcvQueue<String> rcvUp, ProtoSndQueue<String> rcvDown, ProtoRcvQueue<String> sndUp, ProtoSndQueue<String> sndDown) {
                        if (isRcv) {
                            return receiveStatus;
                        }
                        sendCalls.add("application");
                        return ProtoStatus.Stop;
                    }
                });
            }, VrtSoConfig.asDefault());

            assertArrayEquals(new Object[] { "encoded reply to request" }, channel.receiveDataAndReturning("request"));
            assertEquals(List.of("application", "wire"), sendCalls);
        } finally {
            manager.shutdown();
        }
    }

    @Test
    public void nextTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ctx -> ctx //
                .nextDuplex(doNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .nextDuplex(doNextHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("2Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .nextDuplex(doNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt)); // rcv/snd +1

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asDefault());

        ArrayList<Object> output = new ArrayList<>();
        channel.subscribe(PlayLoad::isOutbound, data -> {
            output.add(data.getData());
        });

        WriteRetryTestHelper.awaitCompletion(channel.sendData(123));// SND -> NET
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoNext,1EncDoNext");
        assert output.size() == 1 && output.get(0).equals(123);
    }

    @Test
    public void errorTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ctx -> ctx //
                .nextDuplex(doNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .nextDuplex(doNextHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doThrowHandler("2Enc", encoderFinishCnt, encoderFailedCnt))// rcv/snd(Err) +1
                .nextDuplex(doNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt)); // rcv/snd +1

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asDefault());

        ArrayList<Object> output = new ArrayList<>();
        channel.subscribe(PlayLoad::isOutbound, data -> {
            output.add(data.getError());
        });

        WriteRetryTestHelper.awaitCompletion(channel.sendData(123));// SND -> NET
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoThrow");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "2EncErrThrow,1EncErrNext");
        assert output.size() == 1 && output.get(0) instanceof IllegalArgumentException;
    }

    @Test
    public void retryTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ctx -> ctx //
                .nextDuplex(doNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(doNextHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doRetryHandler("2Enc", encoderFinishCnt, encoderFailedCnt, 2))//
                .nextDuplex(doNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt));

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> output = new ArrayList<>();
        channel.subscribe(PlayLoad::isOutbound, data -> {
            output.add(data.getData());
        });

        WriteRetryTestHelper.awaitCompletion(channel.sendData(123));// SND -> NET
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoRetry,2EncDoRetry,2EncDoRetry,1EncDoNext");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert output.size() == 1 && output.get(0).equals(123);
    }

    @Test
    public void exitTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ctx -> ctx //
                .nextDuplex(doNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(doNextHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doExitHandler("2Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(doNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt));

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> output = new ArrayList<>();
        channel.subscribe(PlayLoad::isOutbound, data -> {
            output.add(data.getData());
        });

        WriteRetryTestHelper.awaitCompletion(channel.sendData(123));// SND -> NET
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoExit");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert output.isEmpty();
    }
}
