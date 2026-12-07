/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package com.example.demo;
import java.net.InetSocketAddress;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.codec.LineBasedFrameHandler;
import net.hasor.neta.codec.string.StringDuplex;

/**
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2014年7月11日
 */
public class AioEchoServer {

    public static void main(String[] args) throws Throwable {
        ProtoInitializer initializer = ctx -> {
            // Keep the LF or CRLF delimiter in the echoed frame.
            ctx.addLastDecoder("max length", new LineBasedFrameHandler(4096, false));
            ctx.addLast("string", new StringDuplex());
        };

        NetManager socket = new NetManager();
        socket.bind(new InetSocketAddress(5567), initializer, SoConfig.TCP());

        String CTRL_C = new String(new byte[] { -17, -65, -67, -17, -65, -67, -17, -65, -67, -17, -65, -67, 6 });
        socket.subscribe(PlayLoad::isInbound, playload -> {
            NetChannel channel = (NetChannel) playload.getSource();
            String str = (String) playload.getData();
            if (StringUtils.equals(CTRL_C, str)) {
                channel.sendData("bye.\n").onFinal(f -> channel.close());
            } else {
                channel.sendData("echo " + str + "\n");
            }
        });

        System.in.read();
    }
}
