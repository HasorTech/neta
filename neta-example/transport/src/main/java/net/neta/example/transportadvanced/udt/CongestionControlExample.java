/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.transportadvanced.udt;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.udt.UdtCongestionContext;
import net.hasor.neta.channel.transport.udt.UdtCongestionController;
import net.hasor.neta.channel.transport.udt.UdtProvider;

/**
 * 给发送端安装一个简单的拥塞控制器。初始窗口为 2 个包，首次收到确认时调到 3。
 *
 * <pre>{@code
 * client -> data -> server
 * client <- ACK  <- server
 * }</pre>
 */
public class CongestionControlExample {
    public static void main(String[] args) throws Exception {
        try (NetManager server = new NetManager(); NetManager client = new NetManager()) {
            var windows = new LinkedBlockingQueue<Integer>();
            var config = UdtProvider.newConfig();
            config.setCongestionControllerFactory(() -> new UdtCongestionController() {
                @Override
                public void onConnect(UdtCongestionContext context) {
                    context.setCongestionWindow(2);
                    System.out.println("初始窗口 " + context.getCongestionWindow());
                }

                @Override
                public void onAcknowledge(UdtCongestionContext context, int nextExpected, int packetsAcknowledged) {
                    // 只演示一次窗口调整，实际算法还要处理丢包和超时。
                    if (packetsAcknowledged > 0 && context.getCongestionWindow() == 2) {
                        context.setCongestionWindow(3);
                        System.out.printf("确认 %d 个包，窗口调整为 %d%n", packetsAcknowledged, context.getCongestionWindow());
                        windows.offer(context.getCongestionWindow());
                    }
                }
            });

            NetListen listener = server.bind(new InetSocketAddress("127.0.0.1", 0), pip -> {
            }, UdtProvider.newConfig());
            NetChannel channel = client.connectSync(listener.getLocalAddr(), pip -> {
            }, config);
            channel.sendData(ByteBuf.wrap(new byte[1024])).get(5, TimeUnit.SECONDS);
            if (!Integer.valueOf(3).equals(windows.poll(5, TimeUnit.SECONDS))) {
                throw new IOException("未观察到 ACK 后的窗口调整");
            }
        }
    }
}
