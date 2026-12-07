/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import net.hasor.cobble.ObjectUtils;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;

public class ChannelIdentityAndAttributeTest extends AbstractStackTest {
    @Test
    public void setAttribute_getAttribute() throws Throwable {
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.setAttribute("key1", "value1");
        channel.setAttribute("key2", 42);

        assert ObjectUtils.equals("value1", channel.getAttribute("key1"));
        assert (Integer) channel.getAttribute("key2") == 42;
        assert channel.getAttribute("nonexistent") == null;

        channel.closeNow();
        neta.shutdown();
    }

    @Test
    public void setAttribute_overwrite() throws Throwable {
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel channel = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        channel.setAttribute("key", "first");
        assert ObjectUtils.equals("first", channel.getAttribute("key"));

        channel.setAttribute("key", "second");
        assert ObjectUtils.equals("second", channel.getAttribute("key"));

        channel.closeNow();
        neta.shutdown();
    }

    @Test
    public void channelId_unique() throws Throwable {
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel ch1 = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        VrtChannel ch2 = (VrtChannel) neta.connectSync(new VrtSocketAddress(2), initializer, VrtSoConfig.asServer());

        assert ch1.getChannelId() != ch2.getChannelId();

        ch1.closeNow();
        ch2.closeNow();
        neta.shutdown();
    }

    @Test
    public void channelAddresses() throws Throwable {
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel ch = (VrtChannel) neta.connectSync(new VrtSocketAddress(42), initializer, VrtSoConfig.asServer());

        assert ch.getLocalAddr() != null;
        assert ch.getRemoteAddr() != null;

        ch.closeNow();
        neta.shutdown();
    }

    @Test
    public void serverMode() throws Throwable {
        ProtoInitializer initializer = ProtoHelper.typed(Integer.class, Integer.class)  //
                .nextDecoder("L1", doNextHandler("a", new ArrayList<>(), new ArrayList<>()))//
                .build();

        NetManager neta = new NetManager();
        VrtChannel ch = (VrtChannel) neta.connectSync(new VrtSocketAddress(1), initializer, VrtSoConfig.asServer());

        assert ch.isServer();
        assert !ch.isClient();
        assert !ch.isListen();

        ch.closeNow();
        neta.shutdown();
    }
}
