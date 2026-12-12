# 原生 UDP

UDP 服务端监听 `0.0.0.0` 或 `::` 时，可开启 PacketInfo 获取每个数据报实际到达的本地 IP。来自同一个客户端的请求如果发往不同的本地 IP，会分配到不同的逻辑通道。`channel.getLocalAddr()` 返回请求到达的本地地址，回包使用该地址作为源地址。

```java
UdpSoConfig config = UdpProvider.newConfig();
config.setRcvPacketSize(4096);
config.setPacketInfoEnabled(true);
```

UDP、DTLS 和 UDT 默认关闭此选项。加密 QUIC 监听通配地址时始终启用，明文 QUIC 可主动开启。绑定具体地址时无需加载原生库。通配监听需要 PacketInfo 但 JNI 不可用时，绑定会失败，可改为监听具体地址。

JVM 按操作系统、架构和 libc 选择 JAR 内的原生库。若运行环境隐藏了 Linux 动态加载器信息，可以用 `-Dneta.udp.native.abi=musl` 明确选择。调试时可以用 `-Dneta.udp.native.library=/absolute/path/to/library` 加载指定原生库。构建方式见 [Neta 原生库构建](../../performance/neta-native-README.md)。

## 验证

在目标系统上运行下列测试，确认相同端口的多个 IP 都能完成加密握手、回显、路径验证和无状态应答。测试默认使用 `127.0.0.2` 作为第二个 IPv4 本机地址。如果系统没有这个地址，用 `-PudpNativeSecondAddress=<本机的另一个IPv4地址>` 指定。

```sh
./gradlew :neta-core:test --tests '*UdpPacketInfoTest' --tests '*QuicWildcardAddressTest' -PudpNativeLibraries=build/udp-native/libraries
```
