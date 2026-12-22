/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.pipeline.slots.write;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.transport.tcp.TcpProvider;

/** A 正在编码，B 占满发送入口。关闭通道后，等待发送 C 的生产者收到关闭异常。 */
public class BackpressureCloseExample {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var started = new CountDownLatch(1);
            var resume = new CountDownLatch(1);
            var pipeline = PendingSendExample.initializer(started, resume);
            var channel = neta.connectSync(listener.getLocalSocketAddress(), pipeline, TcpProvider.newConfig());
            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                channel.sendData("A");
                try {
                    if (!started.await(5, TimeUnit.SECONDS)) {
                        throw new IOException("编码器未启动");
                    }
                    channel.sendData("B");
                    var notification = channel.whenWritable();
                    notification.onFailed(done -> resume.countDown());
                    var closing = channel.close();
                    if (!(notification.getCause() instanceof SoCloseException)) {
                        throw new IOException("等待可写时未收到关闭异常");
                    }
                    System.out.println("通道已关闭，放弃发送 C");
                    if (peer.getInputStream().read() != 'A' || peer.getInputStream().read() != 'B') {
                        throw new IOException("已接受的消息未按序发出");
                    }
                    peer.shutdownOutput();
                    closing.get(5, TimeUnit.SECONDS);
                } finally {
                    resume.countDown();
                }
            }
        }
    }
}
