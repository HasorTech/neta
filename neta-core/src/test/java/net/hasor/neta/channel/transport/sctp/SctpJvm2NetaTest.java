/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import com.sun.nio.sctp.MessageInfo;
import com.sun.nio.sctp.SctpChannel;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.ProtoStatus;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.channel.AbstractSoTest.globalConf;
import static net.hasor.neta.channel.AbstractSoTest.safePort;

public class SctpJvm2NetaTest {
    private boolean checkSupport() {
        try {
            com.sun.nio.sctp.SctpChannel.open();
            return true;
        } catch (Throwable e) {
            return false;
        }
    }

    @Test
    public void jvm2Neta() throws Throwable {
        if (!checkSupport()) {
            return;
        }

        int safePort = safePort();
        InetSocketAddress address = new InetSocketAddress("127.0.0.1", safePort);
        NetManager neta = new NetManager(globalConf());

        AtomicBoolean sctpRead = new AtomicBoolean(false);
        java.util.concurrent.atomic.AtomicReference<ByteBuf> observed = new java.util.concurrent.atomic.AtomicReference<>();

        ProtoInitializer initializer = ctx -> ctx.<SctpMessage, String>nextDecoder((context, src, dst) -> {
            while (src.hasMore()) {
                SctpMessage msg = src.takeMessage();
                ByteBuf data = msg.getByteBuf();
                observed.set(data.retain());
                try {
                    int len = data.readableBytes();
                    byte[] bytes = new byte[len];
                    data.readBytes(bytes);
                    String rcv = new String(bytes);
                    if (StringUtils.equals(rcv, "Hello SCTP")) {
                        sctpRead.set(true);
                    }
                } finally {
                    data.release();
                }
            }
            return ProtoStatus.Next;
        });

        SctpSoConfig sctpConf = new SctpSoConfig();
        sctpConf.setSoReadTimeoutMs(-1);
        neta.bind(address, initializer, sctpConf);

        try {
            // Native Java SCTP Client
            SctpChannel socket = SctpChannel.open();
            socket.connect(address);

            byte[] sendData = "Hello SCTP".getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.wrap(sendData);
            MessageInfo info = MessageInfo.createOutgoing(null, 0); // stream 0
            socket.send(buf, info);
            ThreadUtils.sleep(200);
            socket.close();

            int i = 100 * 50; // max 5 sec
            while (!sctpRead.get()) {
                ThreadUtils.sleep(100);
                i--;
                if (i <= 0) {
                    break;
                }
            }

            if (!sctpRead.get()) {
                throw new RuntimeException("Test timed out - did not receive data");
            }
        } finally {
            try {
                neta.shutdown();
                if (observed.get() != null) {
                    org.junit.jupiter.api.Assertions.assertEquals(1, observed.get().refCnt(), "only the observer may retain received content");
                }
            } finally {
                if (observed.get() != null) {
                    observed.get().release();
                }
            }
        }
    }
}
