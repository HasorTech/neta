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
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class ProtoRcvErrTest extends AbstractStackTest {
    @Test
    public void nextTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)//
                .nextDuplex(errNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .nextDuplex(errNextHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("2Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .nextDuplex(errNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .build();

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> input = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> {
            input.add(data.getError());
        });

        channel.receiveError(new SoException("Test"));
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "1DecErrNext,2DecErrNext,3DecErrNext");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoNext,1EncDoNext");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert input.size() == 1 && StringUtils.equals(((Throwable) input.get(0)).getMessage(), "Test");
    }

    @Test
    public void errorTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)//
                .nextDuplex(errNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .nextDuplex(errThrowHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("2Enc", encoderFinishCnt, encoderFailedCnt)) // rcv(Err)/snd +1
                .nextDuplex(errNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .build();

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> input = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> {
            input.add(data.getError());
        });

        channel.receiveError(new SoException("Test"));
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "1DecErrNext,2DecErrThrow");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert input.isEmpty();
    }

    @Test
    public void retryTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)//
                .nextDuplex(errNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(errRetryHandler("2Dec", decoderFinishCnt, decoderFailedCnt, 2), doNextHandler("2Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(errNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt))//
                .build();

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> input = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> {
            input.add(data.getError());
        });

        channel.receiveError(new SoException("Test"));
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "1DecErrNext,2DecErrRetry,2DecErrRetry,2DecErrRetry,3DecErrNext");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoNext,1EncDoNext");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert input.size() == 1 && StringUtils.equals(((Throwable) input.get(0)).getMessage(), "Test");
    }

    @Test
    public void exitTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)//
                .nextDuplex(errNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(errExitHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("2Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(errNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt))//
                .build();

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> input = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, data -> {
            input.add(data.getError());
        });

        channel.receiveError(new SoException("Test"));
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "1DecErrNext,2DecErrExit");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "2EncDoNext,1EncDoNext");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert input.isEmpty();
    }
}
