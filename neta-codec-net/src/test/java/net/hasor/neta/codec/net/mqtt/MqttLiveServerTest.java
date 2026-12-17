/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Starts a live MQTT echo server on port 18890 for manual sparring with external
 * clients that reach the host directly, for example Node.js MQTT.js, or the
 * {@code mosquitto_pub}/{@code mosquitto_sub} command line clients.
 * <p>
 * The server shuts down once {@code /tmp/neta-echo-stop} appears (or after 180
 * seconds); the external driver asserts its own echo. Verified drivers: MQTT.js
 * over {@code mqtt://127.0.0.1:18890}.
 * @author 赵永春 (zyc@hasor.net)
 */
@Tag("test-fixture")
public class MqttLiveServerTest {
    @Test
    public void runLiveEchoServer() throws Throwable {
        Path stopFile = Path.of("/tmp/neta-echo-stop");
        Path logFile = Path.of("/tmp/neta-echo-received.log");
        Files.deleteIfExists(stopFile);
        Files.deleteIfExists(logFile);

        NetManager neta = new NetManager();
        try {
            // Wildcard bind so containers can reach the server through the host gateway address.
            NetListen listen = neta.bind(new InetSocketAddress(18890), ctx -> {
                ctx.addLast(new MqttDuplex());
                ctx.addLast(new MiniBroker());
            }, TcpProvider.newConfig());
            PrintStream log = new PrintStream(Files.newOutputStream(logFile), true);
            log.println("listening on port " + listen.getListenPort());

            for (int i = 0; i < 180 && !Files.exists(stopFile); i++) {
                Thread.sleep(TimeUnit.SECONDS.toMillis(1));
            }
            // The assertions for this server live with the external driver: an outside
            // client must have received its echo. The server itself only needs to have
            // served until the stop file appeared.
            assertTrue(Files.exists(stopFile), "server was stopped through the stop file");
            listen.close();
        } finally {
            neta.shutdown();
        }
    }
}
