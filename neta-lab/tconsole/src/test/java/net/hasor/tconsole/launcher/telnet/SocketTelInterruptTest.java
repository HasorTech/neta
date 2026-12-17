/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.tconsole.launcher.telnet;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.NetConfig;
import net.hasor.tconsole.TelConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

@Timeout(10)
public class SocketTelInterruptTest {
    @ParameterizedTest
    @ValueSource(strings = { "ff f4", "ff f4 ff fd 06", "03" })
    public void interruptClosesWithoutNewline(String hex) throws Exception {
        try (SocketTelService server = console(); Socket client = connect(server)) {
            client.getOutputStream().write(HexFormat.ofDelimiter(" ").parseHex(hex));
            assertEquals(-1, client.getInputStream().read());
        }
    }

    @Test
    public void interruptCanSpanReads() throws Exception {
        try (SocketTelService server = console(); Socket client = connect(server)) {
            // 等到上一条命令的回复，再发送 IP。此时服务端必须保留未完成的 IAC。
            client.getOutputStream().write(new byte[] { 'p', 'i', 'n', 'g', '\n', (byte) 0xff });
            assertPong(client);
            client.getOutputStream().write(0xf4);
            assertEquals(-1, client.getInputStream().read());
        }
    }

    @Test
    public void interruptDiscardsPartialLineAndFollowingCommand() throws Exception {
        try (SocketTelService server = console(); Socket client = connect(server)) {
            client.getOutputStream().write(new byte[] { 'p', 'i', (byte) 0xff, (byte) 0xf4, 'p', 'i', 'n', 'g', '\n' });
            assertEquals(-1, client.getInputStream().read());
        }
    }

    @Test
    public void optionAndSubnegotiationBytesAreNotInterrupts() throws Exception {
        try (SocketTelService server = console(); Socket client = connect(server)) {
            // DO 03 和子协商中的 03、转义的 FF 后接 F4 都不能被识别成 Ctrl+C。
            client.getOutputStream().write(HexFormat.ofDelimiter(" ").parseHex("ff fd 03 ff fa 18 03 ff ff f4 ff f0"));
            client.getOutputStream().write("ping\r\n".getBytes(StandardCharsets.US_ASCII));
            assertPong(client);
        }
    }

    @Test
    public void interruptBeforeLoginDoesNotSubmitPassword() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        TelConfig config = new TelConfig();
        config.setAuthenticator((session, password) -> {
            attempts.incrementAndGet();
            return false;
        });

        try (SocketTelService server = new SocketTelService(new NetConfig(), config)) {
            server.start("127.0.0.1", 0);
            try (Socket client = connect(server)) {
                assertEquals("Password:\r\n", new String(client.getInputStream().readNBytes(11), StandardCharsets.US_ASCII));
                client.getOutputStream().write(new byte[] { 'a', (byte) 0xff, (byte) 0xf4, '\n' });
                assertEquals(-1, client.getInputStream().read());
                assertEquals(0, attempts.get());
            }
        }
    }

    @Test
    public void interruptOnlyClosesItsOwnSession() throws Exception {
        try (SocketTelService server = console(); Socket first = connect(server); Socket second = connect(server)) {
            first.getOutputStream().write(new byte[] { 'p', 'i', 'n', 'g', '\n', (byte) 0xff });
            assertPong(first);
            second.getOutputStream().write("ping\n".getBytes(StandardCharsets.US_ASCII));
            assertPong(second);

            first.getOutputStream().write(0xf4);
            assertEquals(-1, first.getInputStream().read());
            second.getOutputStream().write("ping\n".getBytes(StandardCharsets.US_ASCII));
            assertPong(second);
        }
    }

    private SocketTelService console() throws Exception {
        TelConfig config = new TelConfig();
        config.setSilent(true);
        SocketTelService server = new SocketTelService(new NetConfig(), config);
        server.addCommand("ping", command -> "pong");
        server.start("127.0.0.1", 0);
        return server;
    }

    private Socket connect(SocketTelService server) throws Exception {
        InetSocketAddress address = (InetSocketAddress) server.getListenAddress();
        Socket client = new Socket(address.getAddress(), address.getPort());
        client.setSoTimeout(3000);
        return client;
    }

    private void assertPong(Socket socket) throws Exception {
        assertEquals("pong\r\n", new String(socket.getInputStream().readNBytes(6), StandardCharsets.US_ASCII));
    }
}
