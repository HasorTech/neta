/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.tconsole.client;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.NetConfig;
import net.hasor.tconsole.TelConfig;
import net.hasor.tconsole.launcher.hosts.HostTelService;
import net.hasor.tconsole.launcher.telnet.SocketTelService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class TelBufferLifecycleTest {
    private long activeAllocations;
    private long activeBytes;

    @BeforeEach
    public void captureAllocations() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        this.activeAllocations = metric.totalActiveAllocations();
        this.activeBytes = metric.totalActiveBytes();
    }

    @AfterEach
    public void allOwnedBuffersAreReleased() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        assertEquals(this.activeAllocations, metric.totalActiveAllocations(), "console retained buffer allocations");
        assertEquals(this.activeBytes, metric.totalActiveBytes(), "console retained buffer bytes");
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeWithoutConnectingReleasesResources() {
        TelClient client = new TelClient();
        client.close();
        client.close();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void failedConnectionReleasesResources() throws Exception {
        try (TelClient client = new TelClient()) {
            client.connectTo(new InetSocketAddress("127.0.0.1", freePort()), 1000);
            assertFalse(client.isConnected());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unicodeReplyAndEofReleaseConnectionBuffers() throws Exception {
        int port = freePort();
        try (SocketTelService server = server(); TelClient client = new TelClient()) {
            server.addCommand("unicode", command -> "中文域名 café 😀");
            server.start(new InetSocketAddress("127.0.0.1", port), address -> true);
            client.connectTo(new InetSocketAddress("127.0.0.1", port));
            assertEquals("中文域名 café 😀", client.sendCommand("unicode"));
            client.sendCommand("exit -next");

            assertEquals("中文域名 café 😀", client.sendCommand("unicode").trim());
            assertFalse(client.isConnected());
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rejectedConnectionReleasesItsReader() throws Exception {
        int port = freePort();
        try (SocketTelService server = server()) {
            server.start(new InetSocketAddress("127.0.0.1", port), address -> false);
            try (Socket peer = new Socket("127.0.0.1", port)) {
                peer.setSoTimeout(5000);
                assertTrue(peer.getInputStream().readAllBytes().length > 0);
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void controlCReleasesTheCurrentInputAndReader() throws Exception {
        int port = freePort();
        try (SocketTelService server = server()) {
            server.start(new InetSocketAddress("127.0.0.1", port), address -> true);
            try (Socket peer = new Socket("127.0.0.1", port)) {
                peer.setSoTimeout(5000);
                peer.getOutputStream().write(new byte[] { (byte) 255, (byte) 244, (byte) 255, (byte) 253, 6 });
                peer.getOutputStream().flush();
                assertEquals(-1, peer.getInputStream().read());
            }
        }
    }

    @Test
    public void hostInputBufferIsReleasedAfterExit() throws Exception {
        for (boolean async : new boolean[] { false, true }) {
            try (HostTelService host = new HostTelService()) {
                host.startAt(async, new StringReader("exit\n"), new StringWriter()).get(3, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    public void hostInputBufferIsReleasedAfterReadFailure() throws Exception {
        try (HostTelService host = new HostTelService()) {
            StringReader input = new StringReader("");
            input.close();
            ExecutionException failure = assertThrows(ExecutionException.class, () -> host.startAt(true, input, new StringWriter()).get(3, TimeUnit.SECONDS));
            assertInstanceOf(IOException.class, failure.getCause());
        }
    }

    @Test
    public void hostInputBufferIsReleasedWhenWelcomeFails() {
        try (HostTelService host = new HostTelService()) {
            StringWriter output = new StringWriter() {
                @Override
                public void write(String message) {
                    throw new IllegalStateException("injected failure");
                }
            };
            assertThrows(IllegalStateException.class, () -> host.startAt(true, new StringReader(""), output));
        }
    }

    private static SocketTelService server() {
        TelConfig config = new TelConfig();
        config.setSilent(true);
        return new SocketTelService(new NetConfig(), config);
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
