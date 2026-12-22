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
import net.hasor.neta.channel.AbstractStackTest;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 */
public class ProtoRcvTest extends AbstractStackTest {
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
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> input = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, data -> {
            input.add(data.getData());
        });

        channel.receiveData(123); // RCV -> SND -> NET
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "1DecDoNext,2DecDoNext,3DecDoNext");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoNext,1EncDoNext");
        assert input.size() == 1 && input.get(0).equals(123);
    }

    @Test
    public void errorTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ctx -> ctx //
                .nextDuplex(doNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt)) // rcv/snd +1
                .nextDuplex(doThrowHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("2Enc", encoderFinishCnt, encoderFailedCnt)) // rcv(Err)/snd +1
                .nextDuplex(doNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt)); // rcv/snd +1

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> input = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, data -> {
            input.add(data.getError());
        });

        channel.receiveData(123); // RCV -> SND -> NET
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "1DecDoNext,2DecDoThrow");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "2DecErrThrow,3DecErrNext");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoNext,1EncDoNext");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert input.size() == 1 && input.get(0) instanceof IllegalArgumentException;
    }

    @Test
    public void retryTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ctx -> ctx //
                .nextDuplex(doNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(doRetryHandler("2Dec", decoderFinishCnt, decoderFailedCnt, 2), doNextHandler("2Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(doNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt));

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> input = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, data -> {
            input.add(data.getData());
        });

        channel.receiveData(123); // RCV -> SND -> NET
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "1DecDoNext,2DecDoRetry,2DecDoRetry,2DecDoRetry,3DecDoNext");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "3EncDoNext,2EncDoNext,1EncDoNext");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert input.size() == 1 && input.get(0).equals(123);
    }

    @Test
    public void exitTest_1() throws Throwable {
        List<String> decoderFinishCnt = new ArrayList<>();
        List<String> decoderFailedCnt = new ArrayList<>();
        List<String> encoderFinishCnt = new ArrayList<>();
        List<String> encoderFailedCnt = new ArrayList<>();

        ProtoInitializer initializer = ctx -> ctx //
                .nextDuplex(doNextHandler("1Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("1Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(doExitHandler("2Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("2Enc", encoderFinishCnt, encoderFailedCnt))//
                .nextDuplex(doNextHandler("3Dec", decoderFinishCnt, decoderFailedCnt), doNextHandler("3Enc", encoderFinishCnt, encoderFailedCnt));

        // use VrtChannel test decoder/encoder
        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, new VrtSoConfig());

        ArrayList<Object> input = new ArrayList<>();
        channel.subscribe(PlayLoad::isInbound, data -> {
            input.add(data.getData());
        });

        channel.receiveData(123); // RCV -> SND -> NET
        channel.whenEventsDelivered().orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
        assert StringUtils.equals(StringUtils.join(decoderFinishCnt.toArray(), ","), "1DecDoNext,2DecDoExit");
        assert StringUtils.equals(StringUtils.join(decoderFailedCnt.toArray(), ","), "");
        assert StringUtils.equals(StringUtils.join(encoderFinishCnt.toArray(), ","), "2EncDoNext,1EncDoNext");
        assert StringUtils.equals(StringUtils.join(encoderFailedCnt.toArray(), ","), "");
        assert input.isEmpty();
    }
}
