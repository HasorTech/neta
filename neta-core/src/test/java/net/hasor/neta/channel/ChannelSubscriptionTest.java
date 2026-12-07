/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

public class ChannelSubscriptionTest extends AbstractStackTest {
    @Test
    public void channelSubscribe_filtersById() throws Throwable {
        List<Object> ch1Messages = Collections.synchronizedList(new ArrayList<>());
        List<Object> ch2Messages = Collections.synchronizedList(new ArrayList<>());

        ProtoInitializer init = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel ch1 = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), init, VrtSoConfig.asServer());

        VrtChannel ch2 = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), init, VrtSoConfig.asServer());

        ch1.subscribe(playLoad -> ch1Messages.add(playLoad.getData()));
        ch2.subscribe(playLoad -> ch2Messages.add(playLoad.getData()));

        ch1.receiveData(100);
        ch2.receiveData(200);
        Thread.sleep(200);

        // ch1 should only get message from ch1
        assert ch1Messages.size() == 1 : "ch1Messages size=" + ch1Messages.size();
        assert (Integer) ch1Messages.get(0) == 100;

        assert ch2Messages.size() == 1 : "ch2Messages size=" + ch2Messages.size();
        assert (Integer) ch2Messages.get(0) == 200;

        ch1.closeNow();
        ch2.closeNow();
        neta.shutdown();
    }

    @Test
    public void channelSubscribe_withPredicate() throws Throwable {
        List<Object> filtered = Collections.synchronizedList(new ArrayList<>());

        ProtoInitializer init = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel ch = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), init, VrtSoConfig.asServer());

        // only accept inbound messages
        ch.subscribe(PlayLoad::isInbound, playLoad -> filtered.add(playLoad.getData()));

        ch.receiveData(42);
        Thread.sleep(200);

        assert filtered.size() == 1;
        assert (Integer) filtered.get(0) == 42;

        ch.closeNow();
        neta.shutdown();
    }

    @Test
    public void unsubscribe_stopsReceiving() throws Throwable {
        List<Object> received = Collections.synchronizedList(new ArrayList<>());

        ProtoInitializer init = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel ch = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), init, VrtSoConfig.asServer());

        SubscribeHolder holder = ch.subscribe(playLoad -> received.add(playLoad.getData()));

        ch.receiveData(1);
        Thread.sleep(100);
        assert received.size() == 1;

        holder.unSubscribe();

        ch.receiveData(2);
        Thread.sleep(100);
        // should not have received the second message
        assert received.size() == 1;

        ch.closeNow();
        neta.shutdown();
    }

    @Test
    public void globalSubscribe_receivesAllChannels() throws Throwable {
        List<Long> channelIds = Collections.synchronizedList(new ArrayList<>());

        ProtoInitializer init = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        neta.getContext().subscribe(p -> true, p -> channelIds.add(p.getSource().getChannelId()));

        VrtChannel ch1 = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), init, VrtSoConfig.asServer());
        VrtChannel ch2 = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), init, VrtSoConfig.asServer());

        ch1.receiveData(1);
        ch2.receiveData(2);
        Thread.sleep(200);

        // global subscriber got messages from both channels
        assert channelIds.size() >= 2;
        assert channelIds.contains(ch1.getChannelId());
        assert channelIds.contains(ch2.getChannelId());

        ch1.closeNow();
        ch2.closeNow();
        neta.shutdown();
    }
}
