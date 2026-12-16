# 协议与独立对端互通

先写清协议版本、Neta 的角色、传输、对端实现和目标行为。按验证范围选入口，同一组报文可分别用于编解码对照和真实连接测试，结果分开记录。

## 确认测试经过的链路

| 现有用例 | 可以证明的行为 |
| --- | --- |
| [MqttNettyInteropTest](../../../../neta-codec-net/src/test/java/net/hasor/neta/codec/net/mqtt/MqttNettyInteropTest.java) | 使用 Netty 的 `EmbeddedChannel` 交叉编码和解码 MQTT 报文，覆盖字节格式及字段含义 |
| [MqttPahoInteropTest](../../../../neta-codec-net/src/test/java/net/hasor/neta/codec/net/mqtt/MqttPahoInteropTest.java) | Eclipse Paho 客户端经 TCP 访问装有 `MqttDuplex` 的 Neta 测试服务端，检查发布与回送 |
| [MqttBrokerInteropTest](../../../../neta-codec-net/src/test/java/net/hasor/neta/codec/net/mqtt/MqttBrokerInteropTest.java) | Neta 作为客户端连接外部 Broker。此类带 `test-fixture` 标签，默认排除 |
| [Http1WirePeer](../../../../neta-codec-http/src/test/java/net/hasor/neta/codec/http/h1/interop/framing/Http1WirePeer.java) | 原始套接字对端控制 HTTP/1 响应字节、半关闭和截断，适合验证异常输入 |
| [QuicKwikStreamExchangeInteropTest](../../../../neta-core/src/test/java/net/hasor/neta/channel/transport/quic/real/stream/QuicKwikStreamExchangeInteropTest.java) | Kwik 与 Neta 通过 UDP 交换流数据，分别覆盖 Neta 客户端和服务端，观察协商版本、TLS、ALPN 和载荷 |
| [Http3AlpnInteropTest](../../../../neta-codec-http/src/test/java/net/hasor/neta/codec/http/h3/interop/Http3AlpnInteropTest.java) | 在 QUIC 连接之上装配 `Http3ConnectionHandler`，验证协议选择和 HTTP/3 请求处理 |

仅根据类名中的 `Interop` 或 `Real` 无法确认是否经过网络。读到实际监听、连接和收发位置，区分字节对照、手工报文、Neta 双端和独立实现。原始对端可制造错误帧，兼容性结论需说明实际运行的对端及版本，不用修改对端行为或隐藏重试来掩盖失败。

## 一个 HTTP 升级拒绝场景

在 [HttpBootTest](../../../../neta-codec-http/src/test/java/net/hasor/neta/codec/http/HttpBootTest.java) 中，`HTTP` 安装请求聚合器，`status` 用带读超时的套接字发送请求并读取首个响应状态。下面沿用这两个已有成员，验证升级策略拒绝时客户端直接收到 403。

```java
@Test
void rejectsUpgradeBeforeContinue() throws Exception {
    // 通过 HTTP/1 设置安装 h2c 升级策略。
    var server = HttpBoot.server() //
            .http1(h1 -> h1.h2c(true).h2cMaxContentLength(4096) //
                    .h2cUpgradePolicy((ctx, request, headers) -> HttpStatus.FORBIDDEN)) //
            .onHttp(HTTP) //
            .build();

    try (NetManager manager = new NetManager()) {
        // 只发请求头，验证服务端在等待正文前给出拒绝结果。
        var address = new InetSocketAddress("127.0.0.1", 0);
        int port = manager.bind(address, server, TcpProvider.newConfig()).getListenPort();
        String headers = "Connection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\n" //
                + "HTTP2-Settings: AAIAAAAA\r\nExpect: 100-continue\r\nContent-Length: 10\r\n";
        assertEquals(403, status(port, headers));
    }
}
```

验证确定的分片边界时，直接分批喂给解码器并检查每步消费量。TCP 可以合并多次写入，不能根据写入次数推断对端的读取边界。

## 按目标验收

- 记录请求与响应方向，核对实际协商结果、消息内容和错误作用范围。流错误需要验证隔离时，检查同连接上其他流。失败测试核对真实错误码、异常或关闭事件，避免把连接失败当成预期拒绝。
- 做 QUIC 合规验证时，将正常、异常和边界场景映射到对应条款，列出独立实现通过真实 UDP 对接 Neta 客户端和服务端的结果。Neta 私有明文模式单列，不能计入 RFC 互通。单次握手不能证明 HTTP/3 请求成功。
- 增加对端依赖时查看所属模块的测试配置。迁移共享夹具时注意 [HTTP 编译脚本](../../../../neta-codec-http/build.gradle) 还编译了 `neta-core` 的 `KwikHttp3Peer.java`。外部 Broker 地址由 [网络协议模块脚本](../../../../neta-codec-net/build.gradle) 中的 `-Pmqtt.test.broker=主机:端口` 传入，仅设置地址或 `--tests` 不会解除标签排除。

下列命令可在仓库根目录分别选择上述 HTTP 装配、Paho 客户端和 Kwik 双向流场景。

```bash
./gradlew :neta-codec-http:test --tests '*HttpBootTest.policyRejectsBeforeContinueAndKeepsOrdinaryRequestsSeparate' --console=plain
./gradlew :neta-codec-net:test --tests '*MqttPahoInteropTest' --console=plain
./gradlew :neta-core:test --tests '*QuicKwikStreamExchangeInteropTest' --console=plain
```
