# 传输协议与管线示例

包名前缀 `net.neta.example`。独立入口自带对端。

| 场景                                              | 包名后缀            | 运行方式                |
|---------------------------------------------------|---------------------|-------------------------|
| [Java 流、Unix 域套接字、子进程](#本地通道)       | `transport`         | 4 个独立入口            |
| [明文回显与证书认证](#基础示例)                   | `transport`、`ssl`  | 20 对，先服务端后客户端 |
| [消息边界、多流与流量控制](#传输协议进阶示例)     | `transportadvanced` | 38 个独立入口           |
| [连接、读写、空闲回收与保活](#超时示例)           | `timeout`           | 20 个独立入口           |
| [监听、收发、订阅与关闭](#通道管理示例)           | `channel`           | 24 个独立入口           |
| [拆帧、字符集、Base64 与 JSON](#内置编解码器示例) | `codec`             | 20 个独立入口           |
| [消息流转、路由与反压](#pipeline-示例)            | `pipeline`          | 58 个独立入口           |
| [握手协商、身份校验与密钥更新](#ssl-专项示例)     | `ssladvanced`       | 46 对，先服务端后客户端 |

## 本地通道

- [StreamLinesExample](src/main/java/net/neta/example/transport/stream/StreamLinesExample.java)　只接入输入流，按行读出 `one`、`two`。
- [UnixEchoExample](src/main/java/net/neta/example/transport/unix/UnixEchoExample.java)　监听临时路径，连接后收到 `echo:ping`。
- [StdioExample](src/main/java/net/neta/example/transport/stdio/StdioExample.java)　Linux 运行 [echo.sh](src/main/resources/stdio/echo.sh)，Windows 运行 [echo.cmd](src/main/resources/stdio/echo.cmd)。写入 `ping` 后，主通道收到 `echo:ping`，错误通道收到 `done`，退出码为 `0`。
- [StdioSignalExample](src/main/java/net/neta/example/transport/stdio/StdioSignalExample.java)　用 `CHECK` 确认进程存活，用 `KILL` 结束进程。

## 基础示例

对比五种传输协议从明文回显到双向认证的过程。

| 场景                        | 观察重点                 |
|-----------------------------|--------------------------|
| [明文回显](#明文回显)       | 按行发送和接收文本       |
| [只做握手](#只做握手)       | 验证证书，不发送业务消息 |
| [单向认证](#单向认证后回显) | 客户端验证服务端         |
| [双向认证](#双向认证后回显) | 双方互验证书             |

### 明文回显

客户端发一行 `ping`，服务端回复 `echo:ping`。看不同协议怎样把数据交给行解码器。

| 协议与用法                  | 包名后缀         | 端口 | 服务端                                                                                | 客户端                                                                                |
|-----------------------------|------------------|------|---------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------|
| TCP 字节流按换行符拆行      | `transport.tcp`  | 9100 | [PlainEchoServer](src/main/java/net/neta/example/transport/tcp/PlainEchoServer.java)  | [PlainEchoClient](src/main/java/net/neta/example/transport/tcp/PlainEchoClient.java)  |
| UDP 数据报中读取一行        | `transport.udp`  | 9201 | [PlainEchoServer](src/main/java/net/neta/example/transport/udp/PlainEchoServer.java)  | [PlainEchoClient](src/main/java/net/neta/example/transport/udp/PlainEchoClient.java)  |
| SCTP 消息转为 `ByteBuf`     | `transport.sctp` | 9301 | [PlainEchoServer](src/main/java/net/neta/example/transport/sctp/PlainEchoServer.java) | [PlainEchoClient](src/main/java/net/neta/example/transport/sctp/PlainEchoClient.java) |
| UDT 开启消息模式后按行解码  | `transport.udt`  | 9401 | [PlainEchoServer](src/main/java/net/neta/example/transport/udt/PlainEchoServer.java)  | [PlainEchoClient](src/main/java/net/neta/example/transport/udt/PlainEchoClient.java)  |
| QUIC 私有明文模式下开双向流 | `transport.quic` | 9501 | [PlainEchoServer](src/main/java/net/neta/example/transport/quic/PlainEchoServer.java) | [PlainEchoClient](src/main/java/net/neta/example/transport/quic/PlainEchoClient.java) |

### 只做握手

客户端用受信任的 CA 验证服务端证书，握手完成后不发送业务数据。

| 协议与用法                        | 包名后缀   | 端口 | 服务端                                                                                    | 客户端                                                                                    |
|-----------------------------------|------------|------|-------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------|
| TCP 管线只装 `SslDuplex`          | `ssl.tcp`  | 9106 | [TrustHandshakeServer](src/main/java/net/neta/example/ssl/tcp/TrustHandshakeServer.java)  | [TrustHandshakeClient](src/main/java/net/neta/example/ssl/tcp/TrustHandshakeClient.java)  |
| UDP 协商 DTLS 1.2                 | `ssl.udp`  | 9206 | [TrustHandshakeServer](src/main/java/net/neta/example/ssl/udp/TrustHandshakeServer.java)  | [TrustHandshakeClient](src/main/java/net/neta/example/ssl/udp/TrustHandshakeClient.java)  |
| SCTP 消息转为字节后交给 TLS       | `ssl.sctp` | 9304 | [TrustHandshakeServer](src/main/java/net/neta/example/ssl/sctp/TrustHandshakeServer.java) | [TrustHandshakeClient](src/main/java/net/neta/example/ssl/sctp/TrustHandshakeClient.java) |
| UDT 在消息模式下握手              | `ssl.udt`  | 9404 | [TrustHandshakeServer](src/main/java/net/neta/example/ssl/udt/TrustHandshakeServer.java)  | [TrustHandshakeClient](src/main/java/net/neta/example/ssl/udt/TrustHandshakeClient.java)  |
| QUIC 连接协商 `neta-echo`，不开流 | `ssl.quic` | 9507 | [TrustHandshakeServer](src/main/java/net/neta/example/ssl/quic/TrustHandshakeServer.java) | [TrustHandshakeClient](src/main/java/net/neta/example/ssl/quic/TrustHandshakeClient.java) |

### 单向认证后回显

客户端只需信任服务端的 CA。握手成功后，双方通过加密通道收发一行文本。

| 协议与用法                | 包名后缀   | 端口 | 服务端                                                                    | 客户端                                                                    |
|---------------------------|------------|------|---------------------------------------------------------------------------|---------------------------------------------------------------------------|
| TCP 解密后按行读取        | `ssl.tcp`  | 9101 | [CAEchoServer](src/main/java/net/neta/example/ssl/tcp/CAEchoServer.java)  | [CAEchoClient](src/main/java/net/neta/example/ssl/tcp/CAEchoClient.java)  |
| UDP 用 DTLS 保护数据报    | `ssl.udp`  | 9202 | [CAEchoServer](src/main/java/net/neta/example/ssl/udp/CAEchoServer.java)  | [CAEchoClient](src/main/java/net/neta/example/ssl/udp/CAEchoClient.java)  |
| SCTP 消息解密后拆行       | `ssl.sctp` | 9302 | [CAEchoServer](src/main/java/net/neta/example/ssl/sctp/CAEchoServer.java) | [CAEchoClient](src/main/java/net/neta/example/ssl/sctp/CAEchoClient.java) |
| UDT 消息经 TLS 加密传输   | `ssl.udt`  | 9402 | [CAEchoServer](src/main/java/net/neta/example/ssl/udt/CAEchoServer.java)  | [CAEchoClient](src/main/java/net/neta/example/ssl/udt/CAEchoClient.java)  |
| QUIC 握手后在双向流上收发 | `ssl.quic` | 9502 | [CAEchoServer](src/main/java/net/neta/example/ssl/quic/CAEchoServer.java) | [CAEchoClient](src/main/java/net/neta/example/ssl/quic/CAEchoClient.java) |

### 双向认证后回显

客户端与服务端互验对方证书后再收发消息。

| 协议与用法             | 包名后缀   | 端口 | 服务端                                                                                    | 客户端                                                                                    |
|------------------------|------------|------|-------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------|
| TCP 字节流             | `ssl.tcp`  | 9102 | [ClientCertEchoServer](src/main/java/net/neta/example/ssl/tcp/ClientCertEchoServer.java)  | [ClientCertEchoClient](src/main/java/net/neta/example/ssl/tcp/ClientCertEchoClient.java)  |
| UDP 数据报（DTLS 1.2） | `ssl.udp`  | 9203 | [ClientCertEchoServer](src/main/java/net/neta/example/ssl/udp/ClientCertEchoServer.java)  | [ClientCertEchoClient](src/main/java/net/neta/example/ssl/udp/ClientCertEchoClient.java)  |
| SCTP 消息              | `ssl.sctp` | 9303 | [ClientCertEchoServer](src/main/java/net/neta/example/ssl/sctp/ClientCertEchoServer.java) | [ClientCertEchoClient](src/main/java/net/neta/example/ssl/sctp/ClientCertEchoClient.java) |
| UDT 消息模式           | `ssl.udt`  | 9403 | [ClientCertEchoServer](src/main/java/net/neta/example/ssl/udt/ClientCertEchoServer.java)  | [ClientCertEchoClient](src/main/java/net/neta/example/ssl/udt/ClientCertEchoClient.java)  |
| QUIC 双向流            | `ssl.quic` | 9503 | [ClientCertEchoServer](src/main/java/net/neta/example/ssl/quic/ClientCertEchoServer.java) | [ClientCertEchoClient](src/main/java/net/neta/example/ssl/quic/ClientCertEchoClient.java) |

## 传输协议进阶示例

比较不同协议的消息边界、流和通道。

| 协议          | 示例重点             |
|---------------|----------------------|
| [TCP](#tcp)   | 字节流边界           |
| [UDP](#udp)   | 数据报与远端地址     |
| [SCTP](#sctp) | 关联、多流与消息分片 |
| [UDT](#udt)   | 消息模式与拥塞控制   |
| [QUIC](#quic) | 子流、流控和连接迁移 |

### TCP

包名 `net.neta.example.transportadvanced.tcp`。观察两次写入的数据如何跨边界读取。

| 运行类                                                                                                   | 观察重点                                                           |
|----------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------|
| [StreamBoundaryExample](src/main/java/net/neta/example/transportadvanced/tcp/StreamBoundaryExample.java) | 分两次写入 AB 和 CD。对端按长度取 A 和 BCD，读取可以跨越写入边界。 |

### UDP

包名 `net.neta.example.transportadvanced.udp`。比较数据报边界和不同远端的逻辑通道。

| 运行类                                                                                                       | 观察重点                                                      |
|--------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------|
| [DatagramBoundaryExample](src/main/java/net/neta/example/transportadvanced/udp/DatagramBoundaryExample.java) | 连发两个数据报，第二包中的换行符不会把它拆成两条消息。        |
| [DatagramSizeExample](src/main/java/net/neta/example/transportadvanced/udp/DatagramSizeExample.java)         | 接收区为 4 字节。ABCDEF 只读到 ABCD，下一包 XY 不受影响。     |
| [PeerChannelExample](src/main/java/net/neta/example/transportadvanced/udp/PeerChannelExample.java)           | A、B 向同一端口交错发包，观察每个远端对应的逻辑通道 ID。      |
| [PeerCloseExample](src/main/java/net/neta/example/transportadvanced/udp/PeerCloseExample.java)               | 关闭 A 的逻辑通道，B 保持原 ID，A 从原端口再发包时获得新 ID。 |
| [RemoteOnlyExample](src/main/java/net/neta/example/transportadvanced/udp/RemoteOnlyExample.java)             | 比较是否允许接收 B 的报文，再验证默认发送目标始终是 A。       |
| [PacketInfoExample](src/main/java/net/neta/example/transportadvanced/udp/PacketInfoExample.java)             | 监听 0.0.0.0，比较请求目的 IP、服务端本地 IP 和回复源 IP。    |

### SCTP

包名 `net.neta.example.transportadvanced.sctp`。观察同一关联上的多流、分片与通知。

| 运行类                                                                                                      | 观察重点                                                            |
|-------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------|
| [SctpMessageExample](src/main/java/net/neta/example/transportadvanced/sctp/SctpMessageExample.java)         | 直接构造和接收 SctpMessage，对照流号、PPID、字节数和正文。          |
| [MultiStreamExample](src/main/java/net/neta/example/transportadvanced/sctp/MultiStreamExample.java)         | 同一关联使用流 0、1，沿原流回复，只核对各流内部的顺序。             |
| [PayloadProtocolExample](src/main/java/net/neta/example/transportadvanced/sctp/PayloadProtocolExample.java) | 按 PPID 将 0x31 0x32 解释为文本 12 或无符号整数 12594。             |
| [UnorderedExample](src/main/java/net/neta/example/transportadvanced/sctp/UnorderedExample.java)             | 连续发送两条消息，核对接收端的 unordered 标志。允许无序不保证乱序。 |
| [MessageFragmentExample](src/main/java/net/neta/example/transportadvanced/sctp/MessageFragmentExample.java) | 接收区为 1 KiB，分段读取一条 4 KiB 消息，由 isComplete 识别末段。   |
| [NotificationExample](src/main/java/net/neta/example/transportadvanced/sctp/NotificationExample.java)       | 先收到普通消息，随后通过事件订阅观察关联关闭通知。                  |

### UDT

包名 `net.neta.example.transportadvanced.udt`。对比流和消息模式，观察连接与拥塞控制。

| 运行类                                                                                                         | 观察重点                                                         |
|----------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------|
| [MessageModeExample](src/main/java/net/neta/example/transportadvanced/udt/MessageModeExample.java)             | 同样写入 4096 字节，比较字节流的实际分段和消息模式下的完整交付。 |
| [UdtMessageExample](src/main/java/net/neta/example/transportadvanced/udt/UdtMessageExample.java)               | 用 UdtMessage 指定有序或允许无序，接收端核对 ordered 和正文。    |
| [RendezvousExample](src/main/java/net/neta/example/transportadvanced/udt/RendezvousExample.java)               | 两端各自绑定约定端口并同时主动连接，全程无需监听器。             |
| [CongestionControlExample](src/main/java/net/neta/example/transportadvanced/udt/CongestionControlExample.java) | 安装自定义控制器。发送端在收到 ACK 后将窗口从 2 个包调到 3 个。  |

### QUIC

包名 `net.neta.example.transportadvanced.quic`。从开流、流控到连接迁移和早期数据。

| 运行类                                                                                                                  | 观察重点                                                              |
|-------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------|
| [VersionExample](src/main/java/net/neta/example/transportadvanced/quic/VersionExample.java)                             | 分别配置 QUIC v1 和 v2，建立连接并完成 PING。两次握手都使用 TLS 1.3。 |
| [BidiStreamExample](src/main/java/net/neta/example/transportadvanced/quic/BidiStreamExample.java)                       | 客户端发送 Q，服务端在原流回复 R，两个方向使用同一流 ID。             |
| [UniStreamExample](src/main/java/net/neta/example/transportadvanced/quic/UniStreamExample.java)                         | 客户端发送 Q，服务端另开反向单向流回复 R，两个方向的流 ID 不同。      |
| [StreamHalfCloseExample](src/main/java/net/neta/example/transportadvanced/quic/StreamHalfCloseExample.java)             | 客户端发送 FIN，服务端收到输入关闭事件后仍能沿原流回复。              |
| [MultiStreamExample](src/main/java/net/neta/example/transportadvanced/quic/MultiStreamExample.java)                     | A 的半行暂未完成，B 先收到回显。补齐 A 后再收到 A 的回显。            |
| [StreamLookupExample](src/main/java/net/neta/example/transportadvanced/quic/StreamLookupExample.java)                   | 列出父连接上的流，按流 ID 找到 B 并向对端发送数据。                   |
| [StreamInitializerExample](src/main/java/net/neta/example/transportadvanced/quic/StreamInitializerExample.java)         | 父连接为新流选择管线。双向流按行交付，单向流每两个字节交付一次。      |
| [QuicMessageExample](src/main/java/net/neta/example/transportadvanced/quic/QuicMessageExample.java)                     | 在子流上发送两段，观察相同流 ID 和末段的 FIN 标志。                   |
| [ChannelModeExample](src/main/java/net/neta/example/transportadvanced/quic/ChannelModeExample.java)                     | 在父连接分配流 ID 并直接收发 QuicMessage，不创建子通道。              |
| [StreamLimitExample](src/main/java/net/neta/example/transportadvanced/quic/StreamLimitExample.java)                     | 双向流名额用尽后开流失败。服务端增加一个名额，客户端重试成功。        |
| [StreamFlowControlExample](src/main/java/net/neta/example/transportadvanced/quic/StreamFlowControlExample.java)         | 客户端先发请求，随后用 MAX_STREAM_DATA 放开该流的回复额度。           |
| [ConnectionFlowControlExample](src/main/java/net/neta/example/transportadvanced/quic/ConnectionFlowControlExample.java) | 两条流共同等待连接额度。服务端用 MAX_DATA 允许接收两个字节。          |
| [StreamPriorityExample](src/main/java/net/neta/example/transportadvanced/quic/StreamPriorityExample.java)               | 两条流排队后先给一个字节的额度，观察优先级对调度的影响。              |
| [StreamResetExample](src/main/java/net/neta/example/transportadvanced/quic/StreamResetExample.java)                     | 发送方重置 A，接收方核对错误码和最终大小，B 继续通信。                |
| [StopSendingExample](src/main/java/net/neta/example/transportadvanced/quic/StopSendingExample.java)                     | 接收方要求停止发送 A，发送方观察异常，B 继续通信。                    |
| [DatagramExample](src/main/java/net/neta/example/transportadvanced/quic/DatagramExample.java)                           | 协商 DATAGRAM 后，使用独立的数据报通道发送位置更新。                  |
| [DatagramLimitExample](src/main/java/net/neta/example/transportadvanced/quic/DatagramLimitExample.java)                 | 对照小报文与超限报文。协商上限包含 DATAGRAM 帧头。                    |
| [PingExample](src/main/java/net/neta/example/transportadvanced/quic/PingExample.java)                                   | 对比单次 PING 的往返时间和连接的平滑往返时间。                        |
| [ConnectionMonitorExample](src/main/java/net/neta/example/transportadvanced/quic/ConnectionMonitorExample.java)         | 对照开流前后的活动流数、发送包号、在途字节及拥塞窗口。                |
| [ConnectionMigrationExample](src/main/java/net/neta/example/transportadvanced/quic/ConnectionMigrationExample.java)     | 客户端迁移到新 UDP 端口，从服务端核对地址变化及原流的复用。           |
| [EarlyDataExample](src/main/java/net/neta/example/transportadvanced/quic/EarlyDataExample.java)                         | 首次连接取得票据，重连后对比早期数据被接受和拒绝时的实际交付方式。    |

## 超时示例

连接超时限制等待时间，读写超时触发通知或重试，空闲超时回收通道。

| 包名后缀            | 运行类                                                                                                                 | 观察重点                                                                |
|---------------------|------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------|
| `timeout.connect`   | [ConnectTimeoutExample](src/main/java/net/neta/example/timeout/connect/ConnectTimeoutExample.java)                     | UDT 连接到不回应握手的 UDP 端口，观察 `setConnectTimeoutMs` 生效。      |
| `timeout.connect`   | [QuicStreamConnectTimeoutExample](src/main/java/net/neta/example/timeout/connect/QuicStreamConnectTimeoutExample.java) | 首次同步开流因本地初始化过慢而超时，再次开流成功。                      |
| `timeout.read`      | [ReadTimeoutExample](src/main/java/net/neta/example/timeout/read/ReadTimeoutExample.java)                              | `setReadTimeout` 检查一次，静默期间触发读超时通知。                     |
| `timeout.read`      | [ReadIdleExample](src/main/java/net/neta/example/timeout/read/ReadIdleExample.java)                                    | TCP 配置 `setSoReadTimeoutMs` 后，持续静默会反复触发通知。              |
| `timeout.read`      | [ReadIdleRecoveryExample](src/main/java/net/neta/example/timeout/read/ReadIdleRecoveryExample.java)                    | 收到读空闲通知后，同一条 TCP 连接仍能接收 A。                           |
| `timeout.read`      | [WaitReceiveExample](src/main/java/net/neta/example/timeout/read/WaitReceiveExample.java)                              | 同步等待新数据，先收到数据，再观察等待超时抛出的异常。                  |
| `timeout.write`     | [WriteTimeoutExample](src/main/java/net/neta/example/timeout/write/WriteTimeoutExample.java)                           | 对端不读，TCP 写入阻塞后触发 `SoWriteTimeoutException`。                |
| `timeout.write`     | [WriteRetryExample](src/main/java/net/neta/example/timeout/write/WriteRetryExample.java)                               | 配置 UDP 底层写超时后延迟 300 ms 重试一次。回环通常首次写入就成功。     |
| `timeout.write`     | [MessageLifetimeExample](src/main/java/net/neta/example/timeout/write/MessageLifetimeExample.java)                     | UDT 消息在提交前超过 TTL，原连接仍能发送下一条消息。                    |
| `timeout.idle`      | [UdpPeerIdleExample](src/main/java/net/neta/example/timeout/idle/UdpPeerIdleExample.java)                              | 客户端退出后，观察服务端逻辑通道数从 1 降为 0。                         |
| `timeout.idle`      | [UdpPeerActivityExample](src/main/java/net/neta/example/timeout/idle/UdpPeerActivityExample.java)                      | 连续收发自动续期，空闲回收后从同一端口发包得到新通道。                  |
| `timeout.idle`      | [UdpPeerEventExample](src/main/java/net/neta/example/timeout/idle/UdpPeerEventExample.java)                            | 没有新数据时，发布本地管线事件也能续期。                                |
| `timeout.idle`      | [QuicConnectionIdleExample](src/main/java/net/neta/example/timeout/idle/QuicConnectionIdleExample.java)                | 两端配置不同的连接空闲上限，观察协商后的连接关闭时间。                  |
| `timeout.idle`      | [QuicStreamIdleExample](src/main/java/net/neta/example/timeout/idle/QuicStreamIdleExample.java)                        | 双向流空闲关闭，原连接仍能 PING 和开流。                                |
| `timeout.keepalive` | [TcpKeepAliveExample](src/main/java/net/neta/example/timeout/keepalive/TcpKeepAliveExample.java)                       | 配置系统 TCP 探测参数，应用层无需发送心跳。实际探测包需抓包观察。       |
| `timeout.keepalive` | [UdpKeepAliveExample](src/main/java/net/neta/example/timeout/keepalive/UdpKeepAliveExample.java)                       | 调用 `keepAlive()`，按配置的空闲时长续期。                              |
| `timeout.keepalive` | [UdpKeepAliveDurationExample](src/main/java/net/neta/example/timeout/keepalive/UdpKeepAliveDurationExample.java)       | 只给 B 指定 3 秒保活时间，对比 A、B 的实际回收时间。                    |
| `timeout.keepalive` | [QuicPingTimeoutExample](src/main/java/net/neta/example/timeout/keepalive/QuicPingTimeoutExample.java)                 | 回环中继在握手后停止转发，观察 PING 超时和连接状态。                    |
| `timeout.custom`    | [RequestTimeoutExample](src/main/java/net/neta/example/timeout/custom/RequestTimeoutExample.java)                      | 收到 A 后用 `ProtoContext.schedule` 启动计时，等不到 B 则回复 timeout。 |
| `timeout.custom`    | [CancelTimeoutExample](src/main/java/net/neta/example/timeout/custom/CancelTimeoutExample.java)                        | B 在期限内到达，调用 `Timeout.cancel()` 取消任务并回复 ok。             |

## 通道管理示例

在 TCP 回环连接上观察通道操作如何影响对端。

| 包名后缀            | 运行类                                                                                                             | 观察重点                                                                                |
|---------------------|--------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------|
| `channel.connect`   | [SyncConnectExample](src/main/java/net/neta/example/channel/connect/SyncConnectExample.java)                       | 等 `connectSync` 返回后，直接在新通道上发送 ping。                                      |
| `channel.connect`   | [AsyncConnectExample](src/main/java/net/neta/example/channel/connect/AsyncConnectExample.java)                     | 在连接完成回调中发出第一行，由对端读取并核对内容。                                      |
| `channel.connect`   | [ConnectFailureExample](src/main/java/net/neta/example/channel/connect/ConnectFailureExample.java)                 | 连接未监听的端口，捕获 `ConnectException`。控制台的 Connect failed 是预期日志。         |
| `channel.listen`    | [AcceptExample](src/main/java/net/neta/example/channel/listen/AcceptExample.java)                                  | 依次接入两条连接，再逐条关闭。对照存活数和每条连接的 `onClose`。                        |
| `channel.listen`    | [SuspendExample](src/main/java/net/neta/example/channel/listen/SuspendExample.java)                                | 暂停接入后 A 仍可通信，B 被关闭。恢复后 C 可以接入。                                    |
| `channel.listen`    | [WaitAcceptExample](src/main/java/net/neta/example/channel/listen/WaitAcceptExample.java)                          | A 已接入时 `waitAnyAccept` 直接返回，`waitAnyNewAccept` 等 B 接入。                     |
| `channel.listen`    | [WaitIdleExample](src/main/java/net/neta/example/channel/listen/WaitIdleExample.java)                              | 关闭 A 后还有 B，关闭 B 后 `waitIdle` 返回。                                            |
| `channel.manage`    | [ChannelInfoExample](src/main/java/net/neta/example/channel/manage/ChannelInfoExample.java)                        | 打印监听器和通道身份，核对两端的本地与远端地址。                                        |
| `channel.manage`    | [ChannelLookupExample](src/main/java/net/neta/example/channel/manage/ChannelLookupExample.java)                    | 服务端按通道 ID 给 B 推送消息，再通知两端结束。A 只收到结束通知。                       |
| `channel.manage`    | [ListenLookupExample](src/main/java/net/neta/example/channel/manage/ListenLookupExample.java)                      | 按端口查找监听器，关闭后再次查找得到 null。                                             |
| `channel.attribute` | [ChannelAttributeExample](src/main/java/net/neta/example/channel/attribute/ChannelAttributeExample.java)           | 两条连接使用同一个属性名，修改 A 的昵称，B 的昵称保持不变。                             |
| `channel.monitor`   | [ChannelMonitorExample](src/main/java/net/neta/example/channel/monitor/ChannelMonitorExample.java)                 | 两轮收发后查看字节数和最近活动时间，计数包含换行符。                                    |
| `channel.message`   | [SendDataExample](src/main/java/net/neta/example/channel/message/SendDataExample.java)                             | 先观察发送任务完成，再由对端读取并核对 hello。                                          |
| `channel.message`   | [BatchSendExample](src/main/java/net/neta/example/channel/message/BatchSendExample.java)                           | 一次提交三条消息，对端依次读到 A、B、C。                                                |
| `channel.subscribe` | [ManagerSubscribeExample](src/main/java/net/neta/example/channel/subscribe/ManagerSubscribeExample.java)           | 在管理器订阅一次，按来源通道识别 A 和 B 的入站消息。                                    |
| `channel.subscribe` | [ChannelSubscribeExample](src/main/java/net/neta/example/channel/subscribe/ChannelSubscribeExample.java)           | 只在 A 上订阅。管理器能收到 B 的消息，A 的回调收不到。                                  |
| `channel.subscribe` | [FilterSubscribeExample](src/main/java/net/neta/example/channel/subscribe/FilterSubscribeExample.java)             | 发送四个数字，只让偶数进入回调。                                                        |
| `channel.subscribe` | [UnsubscribeExample](src/main/java/net/neta/example/channel/subscribe/UnsubscribeExample.java)                     | 第一条之后取消临时订阅，常驻订阅继续接收第二条。                                        |
| `channel.subscribe` | [AsyncSubscriptionExample](src/main/java/net/neta/example/channel/subscribe/AsyncSubscriptionExample.java)         | 观察工作线程解码和执行回调，核对同一通道内的订阅顺序。                                  |
| `channel.subscribe` | [ChannelEventSubscribeExample](src/main/java/net/neta/example/channel/subscribe/ChannelEventSubscribeExample.java) | 对端停止发送，通道收到输入关闭事件后回复 bye。                                          |
| `channel.close`     | [WriteDrainExample](src/main/java/net/neta/example/channel/close/WriteDrainExample.java)                           | 发送后调用 `close()`。对端读到 EOF 时核对消息是否完整。                                 |
| `channel.close`     | [ImmediateCloseExample](src/main/java/net/neta/example/channel/close/ImmediateCloseExample.java)                   | 同样的发送改用 `closeNow()`。未完成的发送任务失败，对端实际收到的字节数随发送进度变化。 |
| `channel.close`     | [ShutdownInputExample](src/main/java/net/neta/example/channel/close/ShutdownInputExample.java)                     | 本地已读完一行请求，调用 `shutdownInput()` 停止接收，再发送答复。                       |
| `channel.close`     | [ShutdownOutputExample](src/main/java/net/neta/example/channel/close/ShutdownOutputExample.java)                   | 本地用 `shutdownOutput()` 标记请求结束，对端读到 EOF 后仍能回复。                       |

## 内置编解码器示例

前两组演示拆帧和字符集转换，后两组演示 Base64 与 JSON 如何分段收发。

| 包名后缀       | 运行类                                                                                                       | 观察重点                                                                  |
|----------------|--------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------|
| `codec.frame`  | [LineFrameExample](src/main/java/net/neta/example/codec/frame/LineFrameExample.java)                         | LF 和 CRLF 都能结束一行，输出 ABC、DEF。                                  |
| `codec.frame`  | [LineKeepDelimiterExample](src/main/java/net/neta/example/codec/frame/LineKeepDelimiterExample.java)         | 关闭行尾剥离，将 LF 和 CRLF 打印为可见的 `\n` 和 `\r\n`。                 |
| `codec.frame`  | [FixedLengthFrameExample](src/main/java/net/neta/example/codec/frame/FixedLengthFrameExample.java)           | 每 3 字节一帧，ABCDEF 拆成 ABC、DEF。                                     |
| `codec.frame`  | [DelimiterFrameExample](src/main/java/net/neta/example/codec/frame/DelimiterFrameExample.java)               | 按竖线切分 ABC 和 DEF，移除分隔符。                                       |
| `codec.frame`  | [MultiDelimiterFrameExample](src/main/java/net/neta/example/codec/frame/MultiDelimiterFrameExample.java)     | 同时识别竖线和双分号，单个分号保留在正文 G;H 中。                         |
| `codec.frame`  | [LengthFieldFrameExample](src/main/java/net/neta/example/codec/frame/LengthFieldFrameExample.java)           | 第二帧先发 4 字节长度，收到 ABC 后补发正文 DEF。                          |
| `codec.frame`  | [LengthFieldOffsetExample](src/main/java/net/neta/example/codec/frame/LengthFieldOffsetExample.java)         | 跳过 2 字节魔数读取长度，剥离 4 字节头部后得到 ABC。                      |
| `codec.frame`  | [LengthFieldAdjustmentExample](src/main/java/net/neta/example/codec/frame/LengthFieldAdjustmentExample.java) | 对比只计正文和包含头部的长度字段，分别使用 0 和 -2 补偿。                 |
| `codec.frame`  | [LengthFieldByteOrderExample](src/main/java/net/neta/example/codec/frame/LengthFieldByteOrderExample.java)   | 对比大端 `00 03` 和小端 `03 00`，两者均表示 3 字节正文。                  |
| `codec.frame`  | [LimitFrameExample](src/main/java/net/neta/example/codec/frame/LimitFrameExample.java)                       | 收齐 8 字节后按最多 3 字节切块，依次交付 ABC、DEF、GH。                   |
| `codec.frame`  | [RangeFrameExample](src/main/java/net/neta/example/codec/frame/RangeFrameExample.java)                       | 每块 3 到 5 字节，首批交付 ABCDE，剩余 FG 等到 H 后一起交付。             |
| `codec.string` | [StringCodecExample](src/main/java/net/neta/example/codec/string/StringCodecExample.java)                    | 客户端以 UTF-8 发出“你好”，以 GBK 读取回显。                              |
| `codec.string` | [StringDuplexExample](src/main/java/net/neta/example/codec/string/StringDuplexExample.java)                  | 收发都使用 UTF-8，由同一个双工器完成转换。                                |
| `codec.string` | [StringCharsetExample](src/main/java/net/neta/example/codec/string/StringCharsetExample.java)                | 对比“你好”在 UTF-8、GBK 和 UTF-16BE 下的回显字节和十六进制值。            |
| `codec.base64` | [Base64StreamExample](src/main/java/net/neta/example/codec/base64/Base64StreamExample.java)                  | 分三次写入 ABCDEFGHIJ，末块才补齐 `Sg==`。                                |
| `codec.base64` | [Base64DuplexExample](src/main/java/net/neta/example/codec/base64/Base64DuplexExample.java)                  | 逐行解码 `YQ==` 和 `YmM=`，将 a 和 bc 分别重新编码后回显。                |
| `codec.json`   | [JsonEncoderExample](src/main/java/net/neta/example/codec/json/JsonEncoderExample.java)                      | 依次发送数组和字符串事件，生成 `["Tom","Jerry"]`。                        |
| `codec.json`   | [JsonPathExample](src/main/java/net/neta/example/codec/json/JsonPathExample.java)                            | 用 `$.users[*][*]['0'].name` 筛选两层数组中的姓名，区分下标和数字字段名。 |
| `codec.json`   | [JsonDuplexExample](src/main/java/net/neta/example/codec/json/JsonDuplexExample.java)                        | 先回显字符串的前 4 个字符，对端收到后才发送余下内容。                     |
| `codec.json`   | [JsonBase64Example](src/main/java/net/neta/example/codec/json/JsonBase64Example.java)                        | 将 `$.file.content` 的字符串片段交给 Base64 解码器，得到 Hello。          |

## Pipeline 示例

从 `FlowExample` 看入站与出站顺序，再看 `ProtoStatus` 如何控制下一步。

| 包名后缀             | 运行类                                                                                                  | 可观察的结果                                                                                                         |
|----------------------|---------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------|
| `pipeline.basic`     | [FlowExample](src/main/java/net/neta/example/pipeline/basic/FlowExample.java)                           | 先看 ping 依次经过 A、B、C，再看 echo:ping 从 C、B、A 返回。                                                         |
| `pipeline.basic`     | [CodecExample](src/main/java/net/neta/example/pipeline/basic/CodecExample.java)                         | 用 `nextDecoder` 和 `nextEncoder` 分别完成 ByteBuf 与 String 的转换。                                                |
| `pipeline.basic`     | [DuplexExample](src/main/java/net/neta/example/pipeline/basic/DuplexExample.java)                       | 同样的收发过程改用 `nextDuplex`，在同一个 text 节点按方向处理。                                                      |
| `pipeline.basic`     | [SendDataExample](src/main/java/net/neta/example/pipeline/basic/SendDataExample.java)                   | `channel.sendData` 从尾部 C 开始，B 内的 `context.sendData` 从 B 开始。对端收到的消息带有实际路径。                  |
| `pipeline.basic`     | [SendEncodedExample](src/main/java/net/neta/example/pipeline/basic/SendEncodedExample.java)             | B 给 ping 加括号，已带括号的 `[ok]` 用 `sendEncoded` 跳过 B，两者都经过 A 补换行。                                   |
| `pipeline.basic`     | [FlushExample](src/main/java/net/neta/example/pipeline/basic/FlushExample.java)                         | 只调用 `channel.flush()`，编码器在空输入下生成 PING。                                                                |
| `pipeline.status`    | [NextExample](src/main/java/net/neta/example/pipeline/status/NextExample.java)                          | B 先用 `offerMessage` 转交 ping，再返回 `Next` 让 C 处理。                                                           |
| `pipeline.status`    | [RetryExample](src/main/java/net/neta/example/pipeline/status/RetryExample.java)                        | A 拆出三个单词，B 每次取一个，连续两次 `Retry` 后才进入 C。                                                          |
| `pipeline.status`    | [StopExample](src/main/java/net/neta/example/pipeline/status/StopExample.java)                          | B 把 pong 放入出站队列并返回 `Stop`。本轮跳过入站 C，仍经 A 发出 pong。                                              |
| `pipeline.status`    | [AbortExample](src/main/java/net/neta/example/pipeline/status/AbortExample.java)                        | B 取走 drop 并返回 `Abort`，本轮不再执行 C 或追加出站处理。同一连接随后仍能回复 ping。                               |
| `pipeline.lifecycle` | [LifecycleExample](src/main/java/net/neta/example/pipeline/lifecycle/LifecycleExample.java)             | 观察一个节点从初始化、激活、收到 ready 事件、处理两条消息到关闭的过程。                                              |
| `pipeline.lifecycle` | [LifecycleOrderExample](src/main/java/net/neta/example/pipeline/lifecycle/LifecycleOrderExample.java)   | 对比 A、B、C 的生命周期回调与收发顺序。出站经过 C、B、A，关闭回调按 A、B、C 执行。                                   |
| `pipeline.lifecycle` | [ErrorHandlingExample](src/main/java/net/neta/example/pipeline/lifecycle/ErrorHandlingExample.java)     | 输入 bad 触发 `NumberFormatException`。observe 记录并传递，reply 调用 `holder.clear()` 并回 ERR。再输入 21 得到 42。 |
| `pipeline.lifecycle` | [ResourceReleaseExample](src/main/java/net/neta/example/pipeline/lifecycle/ResourceReleaseExample.java) | pass 将缓冲交给下游释放，drop 由当前节点释放。对照两条路径的引用计数。                                               |
| `pipeline.close`     | [ReadDrainExample](src/main/java/net/neta/example/pipeline/close/ReadDrainExample.java)                 | 对端发送 AB 后关闭输出。A 占满接收槽位，放行后依次回显 A、B，最后收到的 ! 表示输入关闭事件。                         |

### 上下文示例

观察数据在节点、分区和不同处理轮次之间的可见范围。

| 包名后缀           | 运行类                                                                                                  | 观察重点                                                                      |
|--------------------|---------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------|
| `pipeline.context` | [ContextExample](src/main/java/net/neta/example/pipeline/context/ContextExample.java)                   | count 节点累计行数，reply 节点按类型取回同一个计数器。                        |
| `pipeline.context` | [RootContextExample](src/main/java/net/neta/example/pipeline/context/RootContextExample.java)           | A、B 两个分区通过 `rootContext` 更新同一条连接的总数。                        |
| `pipeline.context` | [ContextIsolationExample](src/main/java/net/neta/example/pipeline/context/ContextIsolationExample.java) | A 覆盖父级的 gray 为 red，B 仍读到 gray。移除覆盖后 A 恢复读取 gray。         |
| `pipeline.context` | [FlashExample](src/main/java/net/neta/example/pipeline/context/FlashExample.java)                       | 第一轮事件中 A 写入的临时值对 B 可见，第二轮 B 读到空值。                     |
| `pipeline.context` | [FindContextExample](src/main/java/net/neta/example/pipeline/context/FindContextExample.java)           | 从管线外分别读取根节点和指定分支上同类型的附件。                              |
| `pipeline.context` | [ScheduleTaskExample](src/main/java/net/neta/example/pipeline/context/ScheduleTaskExample.java)         | 首条消息用 `context.schedule` 安排 200 ms 后刷新，即使没有新写入也会发出 AB。 |

### 事件示例

包名 `net.neta.example.pipeline.event`。B 在 A、B、C 三个节点之间发布事件，比较入站与出站的传播方向。

| 运行类                                                                                      | 发布方法                    | B 处理入站消息时 | B 处理出站消息时 |
|---------------------------------------------------------------------------------------------|-----------------------------|------------------|------------------|
| [FireEventExample](src/main/java/net/neta/example/pipeline/event/FireEventExample.java)     | `fireEvent` 沿当前方向      | B → C            | B → A            |
| [FireReverseExample](src/main/java/net/neta/example/pipeline/event/FireReverseExample.java) | `fireEventReverse` 沿反方向 | B → A            | B → C            |
| [FireRcvExample](src/main/java/net/neta/example/pipeline/event/FireRcvExample.java)         | `fireEventRcv` 固定入站     | B → C            | B → C            |
| [FireSndExample](src/main/java/net/neta/example/pipeline/event/FireSndExample.java)         | `fireEventSnd` 固定出站     | B → A            | B → A            |

### 事件拦截与订阅

事件到达管线边界后，`subscribeEvent` 先通知来源通道的订阅者，再通知全局订阅者。同一级按注册顺序投递。`subscribe` 订阅消息时也遵循这个顺序。

直接在通道上订阅和传入 `channelId` 订阅属于同一级，通道关闭时自动移除。同一通道的消息和事件由工作线程按入队顺序处理，不同通道可并行。需要即时处理的协议逻辑放在管线中。

| 运行类                                                                                            | 观察重点                                                                                      |
|---------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------|
| [ChannelEventExample](src/main/java/net/neta/example/pipeline/event/ChannelEventExample.java)     | 应用调用 `channel.fireEvent`，ready 从入站起点依次经过 A、B、C。                              |
| [EventStopExample](src/main/java/net/neta/example/pipeline/event/EventStopExample.java)           | B 对 pass 返回 true，对 stop 返回 false。入站的 C 和出站的 A 分别核对实际收到的事件和原消息。 |
| [EventSubscribeExample](src/main/java/net/neta/example/pipeline/event/EventSubscribeExample.java) | `subscribeEvent` 订阅字符串事件。B 消费 local、放行 public，外部只收到 public。               |

### 路由示例

静态路由沿用首次选择，动态路由可以逐条选路或主动切换。

| 包名后缀                 | 运行类                                                                                                      | 观察重点                                                                   |
|--------------------------|-------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------|
| `pipeline.route.fixed`   | [InitialRouteExample](src/main/java/net/neta/example/pipeline/route/fixed/InitialRouteExample.java)         | 连接激活时直接选定 A，客户端先收到 Welcome A，再发送消息。                 |
| `pipeline.route.fixed`   | [FixedRouteExample](src/main/java/net/neta/example/pipeline/route/fixed/FixedRouteExample.java)             | 首条消息选中 A，同一连接上的后续消息沿用 A。                               |
| `pipeline.route.fixed`   | [DeferredRouteExample](src/main/java/net/neta/example/pipeline/route/fixed/DeferredRouteExample.java)       | 返回 `null` 保留首行，第二行到齐后用 `peekMessage()` 选路，两行都交给 A。  |
| `pipeline.route.fixed`   | [HandshakeRouteExample](src/main/java/net/neta/example/pipeline/route/fixed/HandshakeRouteExample.java)     | 用 `takeMessage()` 取走 DOUBLE 握手行，分支只处理后续数字 3 和 4。         |
| `pipeline.route.fixed`   | [EventRouteExample](src/main/java/net/neta/example/pipeline/route/fixed/EventRouteExample.java)             | 两条连接分别用 DOUBLE、TRIPLE 事件选路，相同输入 3 得到 6 和 9。           |
| `pipeline.route.dynamic` | [DynamicRouteExample](src/main/java/net/neta/example/pipeline/route/dynamic/DynamicRouteExample.java)       | 一次写入 A:1、B:2、A:3，分三次选路，结果依次来自 A、B、A。                 |
| `pipeline.route.dynamic` | [RouteSwitchExample](src/main/java/net/neta/example/pipeline/route/dynamic/RouteSwitchExample.java)         | 收到 UPGRADE 后调用 switchRoute，下一条消息交给 after 分支。               |
| `pipeline.route.dynamic` | [RouteSwitchSeedExample](src/main/java/net/neta/example/pipeline/route/dynamic/RouteSwitchSeedExample.java) | 加法分支把小计 5 交给乘法分支。继续输入 4、5，得到 20、100。               |
| `pipeline.route.dynamic` | [RouteNextTickExample](src/main/java/net/neta/example/pipeline/route/dynamic/RouteNextTickExample.java)     | PREFIX # 带参数切换，PLAIN 无参数切回。命令回复显示切换前的分支。          |
| `pipeline.route.dynamic` | [RouteEventExample](src/main/java/net/neta/example/pipeline/route/dynamic/RouteEventExample.java)           | A 切到 B，再切回 A。首次激活触发 onActive，切回时 A 收到 ProtoRouteEvent。 |

### 分区示例

包名 `net.neta.example.pipeline.route.partition`。交错输入 A:1、B:2、A:3，按键累加得到 A=4、B=2。

| 运行类                                                                                                                  | 观察重点                                                                         |
|-------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------|
| [PartPipelineReuseExample](src/main/java/net/neta/example/pipeline/route/partition/PartPipelineReuseExample.java)       | A 和 B 交错输入，各自累加，结果汇入父管线。                                      |
| [PartDefaultRoutingExample](src/main/java/net/neta/example/pipeline/route/partition/PartDefaultRoutingExample.java)     | `A:1` 进入 A，单独的 `2`、`4` 进入默认组得到 `default=6`，`help` 由父管线回答。  |
| [PartAcceptOrDropExample](src/main/java/net/neta/example/pipeline/route/partition/PartAcceptOrDropExample.java)         | 只统计 A 和 B。忽略 `C:9` 后，`A:3` 仍能把 A 从 1 加到 4。                       |
| [PartRejectAndReplyExample](src/main/java/net/neta/example/pipeline/route/partition/PartRejectAndReplyExample.java)     | 同样只允许 A 和 B。遇到 `C:9` 时，`onError` 回复错误后关闭连接。                 |
| [PartCreationLockExample](src/main/java/net/neta/example/pipeline/route/partition/PartCreationLockExample.java)         | `A:lock` 暂停新增分组。已有组继续累加，B 从解锁后的第一笔开始累加。              |
| [PartEventByKeyExample](src/main/java/net/neta/example/pipeline/route/partition/PartEventByKeyExample.java)             | 父管线收到 `sum A` 后用 `fireEvent` 查询 A 的小计。查询不存在的 C 不会创建分区。 |
| [PartCloseAndRecreateExample](src/main/java/net/neta/example/pipeline/route/partition/PartCloseAndRecreateExample.java) | `A:END` 结算并申请回收 A。下一笔 `A:5` 得到 `A=5`，B 的小计保留。                |

### 槽位与反压示例

收发槽位按消息条数计算，一批消息按整批所需槽位检查。

| 包名后缀                  | 运行类                                                                                                        | 观察重点                                                                                     |
|---------------------------|---------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------|
| `pipeline.slots.queue`    | [ReceiveSlotExample](src/main/java/net/neta/example/pipeline/slots/queue/ReceiveSlotExample.java)             | 入站将一行拆成 A、B、C、D。reply 的两个接收槽位用完后，C、D 保留在 forward。                 |
| `pipeline.slots.queue`    | [SendSlotExample](src/main/java/net/neta/example/pipeline/slots/queue/SendSlotExample.java)                   | 出站一次提交 A、B、C、D。观察 frame 的两个发送槽位如何释放和复用。                           |
| `pipeline.slots.queue`    | [BatchOfferExample](src/main/java/net/neta/example/pipeline/slots/queue/BatchOfferExample.java)               | 管线内部只剩一格时，批量投递 C、D 返回 false，仍能单独放入 C。                               |
| `pipeline.slots.queue`    | [SlotOverflowExample](src/main/java/net/neta/example/pipeline/slots/queue/SlotOverflowExample.java)           | 发送入口有两个槽位。一次提交 A、B、C 会打印预期的 `ProtoFullException`，调用方拆成两批重试。 |
| `pipeline.slots.queue`    | [DrainQueueExample](src/main/java/net/neta/example/pipeline/slots/queue/DrainQueueExample.java)               | 将前三条中的前两条移入暂存队列，比较放回队首和队尾的消费顺序。                               |
| `pipeline.slots.queue`    | [SubQueueExample](src/main/java/net/neta/example/pipeline/slots/queue/SubQueueExample.java)                   | 暂存后比较 `push` 和 `discard`。提交让下游读到正文，放弃会立即归还槽位。                     |
| `pipeline.slots.recovery` | [SlotRecoveryExample](src/main/java/net/neta/example/pipeline/slots/recovery/SlotRecoveryExample.java)        | 对端只发一次 work。下游取走 work-1 后，上游自动转发 work-2。                                 |
| `pipeline.slots.recovery` | [EventRecoveryExample](src/main/java/net/neta/example/pipeline/slots/recovery/EventRecoveryExample.java)      | 对端只发一次 A。处理器暂停并保留 A，本地 `ready` 事件让它继续处理同一条消息。                |
| `pipeline.slots.recovery` | [PartitionQueueExample](src/main/java/net/neta/example/pipeline/slots/recovery/PartitionQueueExample.java)    | 两个分区分别输出 A、B 和 C、D。父管线只有一个槽位，取走一条后框架自动转交下一条。            |
| `pipeline.slots.read`     | [ReadBackpressureExample](src/main/java/net/neta/example/pipeline/slots/read/ReadBackpressureExample.java)    | 对端一次写入 AB。TCP 每次最多读 1 字节，A 占满入口唯一的槽位，取走 A 后才读取 B。            |
| `pipeline.slots.write`    | [PendingSendExample](src/main/java/net/neta/example/pipeline/slots/write/PendingSendExample.java)             | B 占满发送入口，C 被拒绝，槽位释放后重试。                                                   |
| `pipeline.slots.write`    | [WritableNotifyExample](src/main/java/net/neta/example/pipeline/slots/write/WritableNotifyExample.java)       | 连续发送 100 条消息，不可写时等待 `whenWritable()` 通知，重新检查后从同一条消息恢复发送。    |
| `pipeline.slots.write`    | [BackpressureCloseExample](src/main/java/net/neta/example/pipeline/slots/write/BackpressureCloseExample.java) | 等待发送 C 期间关闭连接，`whenWritable()` 以 `SoCloseException` 结束，生产者放弃 C。         |

## SSL 专项示例

对照握手双方看到的证书、协商参数和连接事件。

| 场景     | 示例                                                                                                              |
|----------|-------------------------------------------------------------------------------------------------------------------|
| 身份校验 | [证书链](#证书链) · [SNI 选证书](#根据-sni-选择证书) · [SAN 验域名](#校验证书中的-san)                            |
| 握手协商 | [应用协议](#应用协议协商) · [版本](#指定-tls-和-dtls-版本) · [密码套件](#协商密码套件)                            |
| 连接行为 | [事件](#订阅握手与关闭事件) · [端口复用](#明文和加密共用端口) · [重协商](#主动重协商) · [密钥更新](#主动更新密钥) |

### 证书链

第一个端口发送完整链，对比客户端出示和省略证书时的结果。第二个端口缺少中间 CA，客户端验链失败。

| 协议 | 包名后缀                     | 端口         | 服务端                                                                                                          | 客户端                                                                                                          |
|------|------------------------------|--------------|-----------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------|
| TCP  | `ssladvanced.certchain.tcp`  | 9103 / 10103 | [CertificateChainServer](src/main/java/net/neta/example/ssladvanced/certchain/tcp/CertificateChainServer.java)  | [CertificateChainClient](src/main/java/net/neta/example/ssladvanced/certchain/tcp/CertificateChainClient.java)  |
| UDP  | `ssladvanced.certchain.udp`  | 9204 / 10204 | [CertificateChainServer](src/main/java/net/neta/example/ssladvanced/certchain/udp/CertificateChainServer.java)  | [CertificateChainClient](src/main/java/net/neta/example/ssladvanced/certchain/udp/CertificateChainClient.java)  |
| SCTP | `ssladvanced.certchain.sctp` | 9318 / 10318 | [CertificateChainServer](src/main/java/net/neta/example/ssladvanced/certchain/sctp/CertificateChainServer.java) | [CertificateChainClient](src/main/java/net/neta/example/ssladvanced/certchain/sctp/CertificateChainClient.java) |
| UDT  | `ssladvanced.certchain.udt`  | 9418 / 10418 | [CertificateChainServer](src/main/java/net/neta/example/ssladvanced/certchain/udt/CertificateChainServer.java)  | [CertificateChainClient](src/main/java/net/neta/example/ssladvanced/certchain/udt/CertificateChainClient.java)  |
| QUIC | `ssladvanced.certchain.quic` | 9504 / 10504 | [CertificateChainServer](src/main/java/net/neta/example/ssladvanced/certchain/quic/CertificateChainServer.java) | [CertificateChainClient](src/main/java/net/neta/example/ssladvanced/certchain/quic/CertificateChainClient.java) |

### 应用协议协商

服务端提供两个协议，客户端只接受 `neta-demo`。握手后两端打印协商结果。

| 协议 | 包名后缀                | 端口 | 服务端                                                                             | 客户端                                                                             |
|------|-------------------------|------|------------------------------------------------------------------------------------|------------------------------------------------------------------------------------|
| TCP  | `ssladvanced.alpn.tcp`  | 9110 | [AlpnServer](src/main/java/net/neta/example/ssladvanced/alpn/tcp/AlpnServer.java)  | [AlpnClient](src/main/java/net/neta/example/ssladvanced/alpn/tcp/AlpnClient.java)  |
| UDP  | `ssladvanced.alpn.udp`  | 9210 | [AlpnServer](src/main/java/net/neta/example/ssladvanced/alpn/udp/AlpnServer.java)  | [AlpnClient](src/main/java/net/neta/example/ssladvanced/alpn/udp/AlpnClient.java)  |
| SCTP | `ssladvanced.alpn.sctp` | 9310 | [AlpnServer](src/main/java/net/neta/example/ssladvanced/alpn/sctp/AlpnServer.java) | [AlpnClient](src/main/java/net/neta/example/ssladvanced/alpn/sctp/AlpnClient.java) |
| UDT  | `ssladvanced.alpn.udt`  | 9410 | [AlpnServer](src/main/java/net/neta/example/ssladvanced/alpn/udt/AlpnServer.java)  | [AlpnClient](src/main/java/net/neta/example/ssladvanced/alpn/udt/AlpnClient.java)  |
| QUIC | `ssladvanced.alpn.quic` | 9506 | [AlpnServer](src/main/java/net/neta/example/ssladvanced/alpn/quic/AlpnServer.java) | [AlpnClient](src/main/java/net/neta/example/ssladvanced/alpn/quic/AlpnClient.java) |

### 根据 SNI 选择证书

客户端用 `api.example.test` 和 `www.example.test` 连接同一端口，对照服务端选出的两张证书。

| 协议 | 包名后缀               | 端口 | 服务端                                                                          | 客户端                                                                          |
|------|------------------------|------|---------------------------------------------------------------------------------|---------------------------------------------------------------------------------|
| TCP  | `ssladvanced.sni.tcp`  | 9113 | [SniServer](src/main/java/net/neta/example/ssladvanced/sni/tcp/SniServer.java)  | [SniClient](src/main/java/net/neta/example/ssladvanced/sni/tcp/SniClient.java)  |
| UDP  | `ssladvanced.sni.udp`  | 9213 | [SniServer](src/main/java/net/neta/example/ssladvanced/sni/udp/SniServer.java)  | [SniClient](src/main/java/net/neta/example/ssladvanced/sni/udp/SniClient.java)  |
| SCTP | `ssladvanced.sni.sctp` | 9313 | [SniServer](src/main/java/net/neta/example/ssladvanced/sni/sctp/SniServer.java) | [SniClient](src/main/java/net/neta/example/ssladvanced/sni/sctp/SniClient.java) |
| UDT  | `ssladvanced.sni.udt`  | 9413 | [SniServer](src/main/java/net/neta/example/ssladvanced/sni/udt/SniServer.java)  | [SniClient](src/main/java/net/neta/example/ssladvanced/sni/udt/SniClient.java)  |
| QUIC | `ssladvanced.sni.quic` | 9513 | [SniServer](src/main/java/net/neta/example/ssladvanced/sni/quic/SniServer.java) | [SniClient](src/main/java/net/neta/example/ssladvanced/sni/quic/SniClient.java) |

### 校验证书中的 SAN

固定 SNI 为 `localhost`，只改变 `setPeerHost`。校验 `localhost` 成功，校验 `missing.example.test` 失败。

| 协议 | 包名后缀               | 端口 | 服务端                                                                          | 客户端                                                                          |
|------|------------------------|------|---------------------------------------------------------------------------------|---------------------------------------------------------------------------------|
| TCP  | `ssladvanced.san.tcp`  | 9111 | [SanServer](src/main/java/net/neta/example/ssladvanced/san/tcp/SanServer.java)  | [SanClient](src/main/java/net/neta/example/ssladvanced/san/tcp/SanClient.java)  |
| UDP  | `ssladvanced.san.udp`  | 9211 | [SanServer](src/main/java/net/neta/example/ssladvanced/san/udp/SanServer.java)  | [SanClient](src/main/java/net/neta/example/ssladvanced/san/udp/SanClient.java)  |
| SCTP | `ssladvanced.san.sctp` | 9311 | [SanServer](src/main/java/net/neta/example/ssladvanced/san/sctp/SanServer.java) | [SanClient](src/main/java/net/neta/example/ssladvanced/san/sctp/SanClient.java) |
| UDT  | `ssladvanced.san.udt`  | 9411 | [SanServer](src/main/java/net/neta/example/ssladvanced/san/udt/SanServer.java)  | [SanClient](src/main/java/net/neta/example/ssladvanced/san/udt/SanClient.java)  |
| QUIC | `ssladvanced.san.quic` | 9511 | [SanServer](src/main/java/net/neta/example/ssladvanced/san/quic/SanServer.java) | [SanClient](src/main/java/net/neta/example/ssladvanced/san/quic/SanClient.java) |

### 指定 TLS 和 DTLS 版本

对照配置与协商结果。TCP、SCTP、UDT 依次测试 TLS 1.3 和 1.2，UDP 依次测试 DTLS 1.2 和 1.3。

| 协议 | 包名后缀                      | 端口         | 服务端                                                                                                         | 客户端                                                                                                         |
|------|-------------------------------|--------------|----------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------|
| TCP  | `ssladvanced.tlsversion.tcp`  | 9112 / 10112 | [ProtocolVersionServer](src/main/java/net/neta/example/ssladvanced/tlsversion/tcp/ProtocolVersionServer.java)  | [ProtocolVersionClient](src/main/java/net/neta/example/ssladvanced/tlsversion/tcp/ProtocolVersionClient.java)  |
| UDP  | `ssladvanced.tlsversion.udp`  | 9212 / 10212 | [ProtocolVersionServer](src/main/java/net/neta/example/ssladvanced/tlsversion/udp/ProtocolVersionServer.java)  | [ProtocolVersionClient](src/main/java/net/neta/example/ssladvanced/tlsversion/udp/ProtocolVersionClient.java)  |
| SCTP | `ssladvanced.tlsversion.sctp` | 9312 / 10312 | [ProtocolVersionServer](src/main/java/net/neta/example/ssladvanced/tlsversion/sctp/ProtocolVersionServer.java) | [ProtocolVersionClient](src/main/java/net/neta/example/ssladvanced/tlsversion/sctp/ProtocolVersionClient.java) |
| UDT  | `ssladvanced.tlsversion.udt`  | 9412 / 10412 | [ProtocolVersionServer](src/main/java/net/neta/example/ssladvanced/tlsversion/udt/ProtocolVersionServer.java)  | [ProtocolVersionClient](src/main/java/net/neta/example/ssladvanced/tlsversion/udt/ProtocolVersionClient.java)  |

### 协商密码套件

QUIC 客户端分两次指定 AES-GCM 和 ChaCha20，核对协商结果。其余协议固定使用 `TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256`。

| 协议 | 包名后缀                  | 端口 | 服务端                                                                                             | 客户端                                                                                             |
|------|---------------------------|------|----------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------|
| TCP  | `ssladvanced.cipher.tcp`  | 9114 | [CipherSuiteServer](src/main/java/net/neta/example/ssladvanced/cipher/tcp/CipherSuiteServer.java)  | [CipherSuiteClient](src/main/java/net/neta/example/ssladvanced/cipher/tcp/CipherSuiteClient.java)  |
| UDP  | `ssladvanced.cipher.udp`  | 9214 | [CipherSuiteServer](src/main/java/net/neta/example/ssladvanced/cipher/udp/CipherSuiteServer.java)  | [CipherSuiteClient](src/main/java/net/neta/example/ssladvanced/cipher/udp/CipherSuiteClient.java)  |
| SCTP | `ssladvanced.cipher.sctp` | 9314 | [CipherSuiteServer](src/main/java/net/neta/example/ssladvanced/cipher/sctp/CipherSuiteServer.java) | [CipherSuiteClient](src/main/java/net/neta/example/ssladvanced/cipher/sctp/CipherSuiteClient.java) |
| UDT  | `ssladvanced.cipher.udt`  | 9414 | [CipherSuiteServer](src/main/java/net/neta/example/ssladvanced/cipher/udt/CipherSuiteServer.java)  | [CipherSuiteClient](src/main/java/net/neta/example/ssladvanced/cipher/udt/CipherSuiteClient.java)  |
| QUIC | `ssladvanced.cipher.quic` | 9514 | [CipherSuiteServer](src/main/java/net/neta/example/ssladvanced/cipher/quic/CipherSuiteServer.java) | [CipherSuiteClient](src/main/java/net/neta/example/ssladvanced/cipher/quic/CipherSuiteClient.java) |

### 订阅握手与关闭事件

用 `subscribeEvent` 订阅 `SslEvent`。客户端握手完成后按 Enter，观察服务端的 `SslCloseNotifyEvent`。QUIC 用 `CONNECTION_CLOSE` 关闭连接。

| 协议 | 包名后缀                 | 端口 | 服务端                                                                                      | 客户端                                                                                      |
|------|--------------------------|------|---------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------|
| TCP  | `ssladvanced.event.tcp`  | 9116 | [SslEventServer](src/main/java/net/neta/example/ssladvanced/event/tcp/SslEventServer.java)  | [SslEventClient](src/main/java/net/neta/example/ssladvanced/event/tcp/SslEventClient.java)  |
| UDP  | `ssladvanced.event.udp`  | 9216 | [SslEventServer](src/main/java/net/neta/example/ssladvanced/event/udp/SslEventServer.java)  | [SslEventClient](src/main/java/net/neta/example/ssladvanced/event/udp/SslEventClient.java)  |
| SCTP | `ssladvanced.event.sctp` | 9316 | [SslEventServer](src/main/java/net/neta/example/ssladvanced/event/sctp/SslEventServer.java) | [SslEventClient](src/main/java/net/neta/example/ssladvanced/event/sctp/SslEventClient.java) |
| UDT  | `ssladvanced.event.udt`  | 9416 | [SslEventServer](src/main/java/net/neta/example/ssladvanced/event/udt/SslEventServer.java)  | [SslEventClient](src/main/java/net/neta/example/ssladvanced/event/udt/SslEventClient.java)  |
| QUIC | `ssladvanced.event.quic` | 9520 | [SslEventServer](src/main/java/net/neta/example/ssladvanced/event/quic/SslEventServer.java) | [SslEventClient](src/main/java/net/neta/example/ssladvanced/event/quic/SslEventClient.java) |

### 明文和加密共用端口

客户端在同一端口分别发送加密和明文请求，对比两次回显。

| 协议 | 包名后缀                           | 端口 | 服务端                                                                                                    | 客户端                                                                                                    |
|------|------------------------------------|------|-----------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------|
| TCP  | `ssladvanced.portunification.tcp`  | 9117 | [SharedPortServer](src/main/java/net/neta/example/ssladvanced/portunification/tcp/SharedPortServer.java)  | [SharedPortClient](src/main/java/net/neta/example/ssladvanced/portunification/tcp/SharedPortClient.java)  |
| UDP  | `ssladvanced.portunification.udp`  | 9217 | [SharedPortServer](src/main/java/net/neta/example/ssladvanced/portunification/udp/SharedPortServer.java)  | [SharedPortClient](src/main/java/net/neta/example/ssladvanced/portunification/udp/SharedPortClient.java)  |
| SCTP | `ssladvanced.portunification.sctp` | 9317 | [SharedPortServer](src/main/java/net/neta/example/ssladvanced/portunification/sctp/SharedPortServer.java) | [SharedPortClient](src/main/java/net/neta/example/ssladvanced/portunification/sctp/SharedPortClient.java) |
| UDT  | `ssladvanced.portunification.udt`  | 9417 | [SharedPortServer](src/main/java/net/neta/example/ssladvanced/portunification/udt/SharedPortServer.java)  | [SharedPortClient](src/main/java/net/neta/example/ssladvanced/portunification/udt/SharedPortClient.java)  |

### 主动重协商

在同一条 TLS 1.2 或 DTLS 1.2 连接上发起第二次握手，观察 `initial=false`。

| 协议 | 包名后缀                         | 端口 | 服务端                                                                                                        | 客户端                                                                                                        |
|------|----------------------------------|------|---------------------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------|
| TCP  | `ssladvanced.renegotiation.tcp`  | 9120 | [RenegotiationServer](src/main/java/net/neta/example/ssladvanced/renegotiation/tcp/RenegotiationServer.java)  | [RenegotiationClient](src/main/java/net/neta/example/ssladvanced/renegotiation/tcp/RenegotiationClient.java)  |
| UDP  | `ssladvanced.renegotiation.udp`  | 9121 | [RenegotiationServer](src/main/java/net/neta/example/ssladvanced/renegotiation/udp/RenegotiationServer.java)  | [RenegotiationClient](src/main/java/net/neta/example/ssladvanced/renegotiation/udp/RenegotiationClient.java)  |
| SCTP | `ssladvanced.renegotiation.sctp` | 9320 | [RenegotiationServer](src/main/java/net/neta/example/ssladvanced/renegotiation/sctp/RenegotiationServer.java) | [RenegotiationClient](src/main/java/net/neta/example/ssladvanced/renegotiation/sctp/RenegotiationClient.java) |
| UDT  | `ssladvanced.renegotiation.udt`  | 9420 | [RenegotiationServer](src/main/java/net/neta/example/ssladvanced/renegotiation/udt/RenegotiationServer.java)  | [RenegotiationClient](src/main/java/net/neta/example/ssladvanced/renegotiation/udt/RenegotiationClient.java)  |

### 主动更新密钥

在同一连接上更新密钥，确认更新前后都能收到回显。

| 协议 | 包名后缀                     | 端口 | 服务端                                                                                            | 客户端                                                                                            |
|------|------------------------------|------|---------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------|
| TCP  | `ssladvanced.keyupdate.tcp`  | 9122 | [KeyUpdateServer](src/main/java/net/neta/example/ssladvanced/keyupdate/tcp/KeyUpdateServer.java)  | [KeyUpdateClient](src/main/java/net/neta/example/ssladvanced/keyupdate/tcp/KeyUpdateClient.java)  |
| SCTP | `ssladvanced.keyupdate.sctp` | 9322 | [KeyUpdateServer](src/main/java/net/neta/example/ssladvanced/keyupdate/sctp/KeyUpdateServer.java) | [KeyUpdateClient](src/main/java/net/neta/example/ssladvanced/keyupdate/sctp/KeyUpdateClient.java) |
| UDT  | `ssladvanced.keyupdate.udt`  | 9422 | [KeyUpdateServer](src/main/java/net/neta/example/ssladvanced/keyupdate/udt/KeyUpdateServer.java)  | [KeyUpdateClient](src/main/java/net/neta/example/ssladvanced/keyupdate/udt/KeyUpdateClient.java)  |
| QUIC | `ssladvanced.keyupdate.quic` | 9522 | [KeyUpdateServer](src/main/java/net/neta/example/ssladvanced/keyupdate/quic/KeyUpdateServer.java) | [KeyUpdateClient](src/main/java/net/neta/example/ssladvanced/keyupdate/quic/KeyUpdateClient.java) |
