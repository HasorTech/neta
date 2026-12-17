/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.net.mqtt;
import java.net.InetSocketAddress;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Ports;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;

/** 每个 Broker 启动一次。各版本使用独立连接、客户端 ID 和主题。 */
@Testcontainers
class MqttBrokerInteropTest {
    private static final ExposedPort TCP  = ExposedPort.tcp(1883);
    private static final ExposedPort WS   = ExposedPort.tcp(8083);
    private static final ExposedPort WSS  = ExposedPort.tcp(8084);
    private static final ExposedPort QUIC = ExposedPort.udp(14567);

    @Container
    private static final GenericContainer<?> MOSQUITTO = broker("eclipse-mosquitto:2", TCP)//
            .withCopyToContainer(Transferable.of("listener 1883\nallow_anonymous true\n"), "/mosquitto/config/mosquitto.conf")//
            .waitingFor(Wait.forLogMessage(".*mosquitto version .* running.*", 1));

    @Container
    private static final GenericContainer<?> EMQX = broker("emqx/emqx:5.8", WS, WSS, QUIC)//
            .withCopyFileToContainer(MountableFile.forClasspathResource("ssl/server.crt"), "/opt/emqx/etc/certs/test.crt")//
            .withCopyFileToContainer(MountableFile.forClasspathResource("ssl/server.pem", 0644), "/opt/emqx/etc/certs/test.pem")//
            .withEnv("EMQX_LISTENERS__WSS__DEFAULT__SSL_OPTIONS__CERTFILE", "/opt/emqx/etc/certs/test.crt")//
            .withEnv("EMQX_LISTENERS__WSS__DEFAULT__SSL_OPTIONS__KEYFILE", "/opt/emqx/etc/certs/test.pem")//
            .withEnv("EMQX_LISTENERS__QUIC__DEFAULT__BIND", "14567")//
            .withEnv("EMQX_LISTENERS__QUIC__DEFAULT__SSL_OPTIONS__CERTFILE", "/opt/emqx/etc/certs/test.crt")//
            .withEnv("EMQX_LISTENERS__QUIC__DEFAULT__SSL_OPTIONS__KEYFILE", "/opt/emqx/etc/certs/test.pem")//
            .waitingFor(Wait.forLogMessage(".*EMQX .* is running.*", 1));

    @ParameterizedTest
    @EnumSource(MqttVersion.class)
    void tcp(MqttVersion version) throws Exception {
        try (NetManager neta = new NetManager()) {
            var channel = neta.connectSync(address(MOSQUITTO, TCP), ctx -> ctx.addLast(new MqttDuplex()), TcpProvider.newConfig());
            MqttExchange.exchange(channel, version);
        }
    }

    @ParameterizedTest
    @EnumSource(MqttVersion.class)
    void webSocket(MqttVersion version) throws Exception {
        try (NetManager neta = new NetManager()) {
            MqttExchange.exchange(MqttWebSocketTest.connect(neta, address(EMQX, WS), false), version);
        }
    }

    @ParameterizedTest
    @EnumSource(MqttVersion.class)
    void secureWebSocket(MqttVersion version) throws Exception {
        try (NetManager neta = new NetManager()) {
            MqttExchange.exchange(MqttWebSocketTest.connect(neta, address(EMQX, WSS), true), version);
        }
    }

    @ParameterizedTest
    @EnumSource(MqttVersion.class)
    void quic(MqttVersion version) throws Exception {
        try (NetManager neta = new NetManager()) {
            MqttExchange.exchange(MqttQuicTest.connect(neta, address(EMQX, QUIC)), version);
        }
    }

    // 只发布回环端口。Docker 为 TCP 和 UDP 分别分配空闲端口。
    private static GenericContainer<?> broker(String image, ExposedPort... ports) {
        return new GenericContainer<>(image).withCreateContainerCmdModifier(cmd -> {
            var bindings = new Ports();
            for (var port : ports) {
                bindings.bind(port, Ports.Binding.bindIp("127.0.0.1"));
            }
            cmd.withExposedPorts(ports);
            cmd.getHostConfig().withPortBindings(bindings);
        });
    }

    private static InetSocketAddress address(GenericContainer<?> broker, ExposedPort port) {
        var binding = broker.getContainerInfo().getNetworkSettings().getPorts().getBindings().get(port)[0];
        return new InetSocketAddress(binding.getHostIp(), Integer.parseInt(binding.getHostPortSpec()));
    }
}
