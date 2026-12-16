/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import com.sun.nio.sctp.MessageInfo;
import com.sun.nio.sctp.SctpChannel;
import com.sun.nio.sctp.SctpServerChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.abort;

public class SctpSimpleTest {
    @Test
    @Timeout(10)
    public void testSimpleSctp() throws Exception {
        SctpServerChannel server;
        try {
            server = SctpServerChannel.open();
        } catch (UnsupportedOperationException | UnsatisfiedLinkError unsupported) {
            abort("SCTP unavailable on this platform");
            return;
        }

        try (server; SctpChannel client = SctpChannel.open()) {
            server.bind(new InetSocketAddress("127.0.0.1", 0));
            assertTrue(client.connect(server.getAllLocalAddresses().iterator().next()));

            try (SctpChannel peer = server.accept()) {
                byte[] data = "hello".getBytes(StandardCharsets.US_ASCII);
                assertEquals(data.length, client.send(ByteBuffer.wrap(data), MessageInfo.createOutgoing(null, 0)));

                ByteBuffer received = ByteBuffer.allocate(data.length);
                MessageInfo info = peer.receive(received, null, null);
                assertTrue(info.isComplete());
                assertEquals(data.length, info.bytes());
                assertArrayEquals(data, received.array());
            }
        }
    }
}
