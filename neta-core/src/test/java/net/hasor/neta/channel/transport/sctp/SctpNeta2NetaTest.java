/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.net.InetSocketAddress;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.codec.HandlerUtils;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.channel.AbstractSoTest.globalConf;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class SctpNeta2NetaTest {

    private static ProtoInitializer messageStack(BlockingQueue<String> messages) {
        return ProtoHelper.typed(SctpMessage.class, ByteBuf.class).nextDecoder((ProtoHandler<SctpMessage, ByteBuf>) (context, src, dst) -> {
            while (src.hasMore()) {
                dst.offerMessage(src.takeMessage().getByteBuf());
            }
            return ProtoStatus.Next;
        }).nextDuplex("String", HandlerUtils::doDecoder1, HandlerUtils::doEncoder1).nextDecoder((ProtoHandler<String, String>) (context, src, dst) -> {
            while (src.hasMore()) {
                messages.add(src.takeMessage());
            }
            return ProtoStatus.Next;
        }).build();
    }

    private boolean checkSupport() {
        try {
            com.sun.nio.sctp.SctpChannel.open().close();
            return true;
        } catch (Throwable e) {
            return false;
        }
    }

    @Test
    public void sctpWrite_Test() throws Throwable {
        assumeTrue(checkSupport());
        BlockingQueue<String> requests = new LinkedBlockingQueue<>();
        BlockingQueue<String> replies = new LinkedBlockingQueue<>();
        BlockingQueue<SoChannel<?>> connections = new LinkedBlockingQueue<>();

        try (NetManager neta = new NetManager(globalConf())) {
            SctpSoConfig config = SctpProvider.newConfig();
            NetListen listen = neta.bind(new InetSocketAddress("127.0.0.1", 0), messageStack(requests), config);
            listen.onAccept(connections::add);

            NetChannel client = neta.connectAsync(listen.getLocalAddr(), messageStack(replies), config).get(5, TimeUnit.SECONDS);
            client.sendData("first\n");
            assertEquals("first", requests.poll(5, TimeUnit.SECONDS));
            NetChannel server = (NetChannel) connections.poll(5, TimeUnit.SECONDS);
            assertNotNull(server);
            server.sendData("reply\n");
            assertEquals("reply", replies.poll(5, TimeUnit.SECONDS));

            // A second read on the same socket must reuse the accepted channel.
            client.sendData("second\n");
            assertEquals("second", requests.poll(5, TimeUnit.SECONDS));
            assertEquals(1, listen.getChannelCount());
            assertSame(server, listen.findChannel(server.getChannelId()));

            server.onClose(connections::add);
            client.close();
            assertSame(server, connections.poll(5, TimeUnit.SECONDS));
        }
    }
}
