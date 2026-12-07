/*
 * Copyright 2015-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.tconsole.launcher.telnet;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetConfig;
import net.hasor.tconsole.TelConfig;
import net.hasor.tconsole.client.TelClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
public class SocketTelAuthenticationTest {
    @Test
    public void passwordPromptPrecedesCommands() throws Exception {
        // 自定义验证器接收原始口令，并可读取会话信息。
        TelConfig config = new TelConfig();
        config.setAuthenticator((session, password) -> session.getSessionID() != null && session.currentCounter() == 0 && StringUtils.equals(password, " secret "));
        AtomicInteger calls = new AtomicInteger();
        try (SocketTelService server = new SocketTelService(new NetConfig(), config)) {
            server.addCommand("probe", command -> "executed " + calls.incrementAndGet());
            server.start("127.0.0.1", 0);
            try (Socket socket = new Socket("127.0.0.1", ((InetSocketAddress) server.getListenAddress()).getPort())) {
                // 命令名先被当成错误口令，不查找或执行命令。
                assertEquals("Password:\r\n", this.readUntil(socket, "\n"));
                this.writeLine(socket, "probe");

                assertTrue(this.readUntil(socket, "Password:\r\n").contains("Invalid password."));
                assertEquals(0, calls.get());

                // 口令保留首尾空格，认证完成后才执行后续命令。
                this.writeLine(socket, " secret ");
                assertTrue(this.readUntil(socket, "tConsole>").contains("Authentication successful."));
                this.writeLine(socket, "probe");
                assertTrue(this.readUntil(socket, "tConsole>").contains("executed 1"));
            }
        }
    }

    @Test
    public void thirdFailureClosesConnectionAndDiscardsQueuedCommands() throws Exception {
        // 默认最多三次失败，达到上限后不能继续处理同一包中的命令。
        TelConfig config = new TelConfig();
        config.setAuthenticator((session, password) -> StringUtils.equals(password, "secret"));
        AtomicInteger calls = new AtomicInteger();
        try (SocketTelService server = new SocketTelService(new NetConfig(), config)) {
            server.addCommand("probe", command -> "executed " + calls.incrementAndGet());
            server.start("127.0.0.1", 0);
            try (Socket socket = new Socket("127.0.0.1", ((InetSocketAddress) server.getListenAddress()).getPort())) {
                this.readUntil(socket, "\n");
                this.writeLine(socket, "wrong\nwrong\nwrong\nsecret\nprobe");
                String response = this.readUntil(socket, null);
                assertTrue(response.contains("Too many authentication failures."), response);
                assertFalse(response.contains("Authentication successful."), response);
                assertEquals(0, calls.get());
            }
        }
    }

    @Test
    public void unlimitedFailuresAllowLaterSuccessfulAuthentication() throws Exception {
        // -1 不限制失败次数。
        TelConfig config = new TelConfig();
        config.setMaxAuthenticationFailures(-1);
        config.setAuthenticator((session, password) -> StringUtils.equals(password, "secret"));
        try (SocketTelService server = new SocketTelService(new NetConfig(), config)) {
            server.start("127.0.0.1", 0);
            try (Socket socket = new Socket("127.0.0.1", ((InetSocketAddress) server.getListenAddress()).getPort())) {
                this.readUntil(socket, "\n");
                this.writeLine(socket, "wrong\nwrong\nwrong\nwrong\nsecret");
                String response = this.readUntil(socket, "tConsole>");
                assertTrue(response.contains("Authentication successful."), response);
                assertFalse(response.contains("Too many"), response);
                this.writeLine(socket, "help");
                assertTrue(this.readUntil(socket, "tConsole>").contains("quit"));
            }
        }
    }

    @Test
    public void configuredFailureLimitClosesOnFirstFailure() throws Exception {
        // 覆盖默认次数，每次连接分别计数。
        TelConfig config = new TelConfig();
        config.setMaxAuthenticationFailures(1);
        config.setAuthenticator((session, password) -> false);
        try (SocketTelService server = new SocketTelService(new NetConfig(), config)) {
            server.start("127.0.0.1", 0);
            try (Socket socket = new Socket("127.0.0.1", ((InetSocketAddress) server.getListenAddress()).getPort())) {
                this.readUntil(socket, "\n");
                this.writeLine(socket, "wrong");
                assertTrue(this.readUntil(socket, null).contains("Too many authentication failures."));
            }
        }
    }

    @Test
    public void verifierExceptionFailsClosedWithoutDisclosingDetails() throws Exception {
        // 校验器异常也按失败计数，不泄露校验器的异常内容。
        TelConfig config = new TelConfig();
        config.setMaxAuthenticationFailures(1);
        config.setAuthenticator((session, password) -> {
            throw new IllegalStateException("secret-in-error");
        });
        try (SocketTelService server = new SocketTelService(new NetConfig(), config)) {
            server.start("127.0.0.1", 0);
            try (Socket socket = new Socket("127.0.0.1", ((InetSocketAddress) server.getListenAddress()).getPort())) {
                this.readUntil(socket, "\n");
                this.writeLine(socket, "wrong");
                String response = this.readUntil(socket, null);
                assertTrue(response.contains("Too many authentication failures."), response);
                assertFalse(response.contains("secret-in-error"), response);
            }
        }
    }

    @Test
    public void javaClientAuthenticatesBeforeSettingSessionOptions() throws Exception {
        // Java 客户端先响应 Password，再发送静默模式和结束标记。
        TelConfig config = new TelConfig();
        config.setAuthenticator((session, password) -> StringUtils.equals(password, "secret"));
        try (SocketTelService server = new SocketTelService(new NetConfig(), config); //
             TelClient client = new TelClient()) {
            server.start("127.0.0.1", 0);
            client.setPassword("secret");
            client.connectTo(server.getListenAddress(), 3000);

            assertTrue(client.isConnected());
            assertTrue(client.sendCommand("help", 3000).contains("quit"));
        }
    }

    @Test
    public void javaClientRejectsWrongPassword() throws Exception {
        // Java 客户端认证失败后关闭自身连接，不把后续配置行当作密码发送。
        TelConfig config = new TelConfig();
        config.setAuthenticator((session, password) -> StringUtils.equals(password, "secret"));
        try (SocketTelService server = new SocketTelService(new NetConfig(), config); //
             TelClient client = new TelClient()) {
            server.start("127.0.0.1", 0);
            client.setPassword("wrong");
            client.connectTo(server.getListenAddress(), 3000);
            assertFalse(client.isConnected());
        }
    }

    @Test
    public void invalidFailureLimitIsRejected() {
        // 除 -1 外，只接受正数。
        TelConfig config = new TelConfig();
        assertThrows(IllegalArgumentException.class, () -> config.setMaxAuthenticationFailures(0));
        assertThrows(IllegalArgumentException.class, () -> config.setMaxAuthenticationFailures(-2));
    }

    private String readUntil(Socket socket, String marker) throws Exception {
        socket.setSoTimeout(3000);
        StringBuilder response = new StringBuilder();
        int value;
        while ((value = socket.getInputStream().read()) != -1) {
            response.append((char) value);
            if (marker != null && response.toString().endsWith(marker)) {
                break;
            }
        }

        return response.toString();
    }

    private void writeLine(Socket socket, String value) throws Exception {
        socket.getOutputStream().write((value + "\r\n").getBytes(StandardCharsets.UTF_8));
        socket.getOutputStream().flush();
    }
}
