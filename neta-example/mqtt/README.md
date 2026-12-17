# MQTT 编解码示例

包名前缀 `net.neta.example.mqtt`。从不同传输方式、协议版本和编解码配置观察 MQTT 报文收发。

| 场景 | 包名后缀 | 运行方式 |
| --- | --- | --- |
| [发布消息并收到确认](#传输方式) | `transport.*`、`tls.*` | 18 对，先服务端后客户端 |
| [比较 CONNECT 版本](#协议版本) | `version` | 1 个服务端搭配 3 个客户端 |
| [装配编解码器和设置报文上限](#编解码器配置) | `advanced.codec` | 10 个独立入口，自动启动 JDK Socket 对端 |
| [和第三方 SDK 互发消息](#第三方互通) | `support.*` | 6 个独立入口，自动启动本地 Broker 和对端 |

## 传输方式

发布 `room/temperature=23°C`，核对 `PUBLISH` 和 `PUBACK` 的报文 ID。

| 传输场景 | 消息交换 |
| --- | --- |
| [明文传输](#明文传输) | 比较字节流、数据报、HTTP 正文和 WebSocket |
| [加密传输](#加密传输) | 观察相同消息在加密连接中的收发 |

### 明文传输

用不同传输方式发送 MQTT 5 消息。QUIC 和 HTTP/3 使用 Neta 私有明文模式。

| 场景 | 包名后缀 | 端口 | 先运行服务端 | 再运行客户端 |
| --- | --- | --- | --- | --- |
| TCP 字节流收发 MQTT | `transport.tcp` | 11881 | [TcpServer](src/main/java/net/neta/example/mqtt/transport/tcp/TcpServer.java) | [TcpClient](src/main/java/net/neta/example/mqtt/transport/tcp/TcpClient.java) |
| UDP 每个数据报装一条报文 | `transport.udp` | 11882 | [UdpServer](src/main/java/net/neta/example/mqtt/transport/udp/UdpServer.java) | [UdpClient](src/main/java/net/neta/example/mqtt/transport/udp/UdpClient.java) |
| QUIC 双向流收发 | `transport.quic` | 11883 | [QuicServer](src/main/java/net/neta/example/mqtt/transport/quic/QuicServer.java) | [QuicClient](src/main/java/net/neta/example/mqtt/transport/quic/QuicClient.java) |
| HTTP/1.1 用 POST 正文发布 | `transport.http1` | 11884 | [Http1Server](src/main/java/net/neta/example/mqtt/transport/http1/Http1Server.java) | [Http1Client](src/main/java/net/neta/example/mqtt/transport/http1/Http1Client.java) |
| HTTP/2 在流 1 上收发请求和确认 | `transport.http2` | 11885 | [Http2Server](src/main/java/net/neta/example/mqtt/transport/http2/Http2Server.java) | [Http2Client](src/main/java/net/neta/example/mqtt/transport/http2/Http2Client.java) |
| HTTP/3 用请求流传递报文 | `transport.http3` | 11886 | [Http3Server](src/main/java/net/neta/example/mqtt/transport/http3/Http3Server.java) | [Http3Client](src/main/java/net/neta/example/mqtt/transport/http3/Http3Client.java) |
| HTTP/1.1 Upgrade 到 WebSocket | `transport.websocket.http1` | 11887 | [Http1WsServer](src/main/java/net/neta/example/mqtt/transport/websocket/http1/Http1WsServer.java) | [Http1WsClient](src/main/java/net/neta/example/mqtt/transport/websocket/http1/Http1WsClient.java) |
| HTTP/2 扩展 CONNECT 建立 WebSocket | `transport.websocket.http2` | 11888 | [Http2WsServer](src/main/java/net/neta/example/mqtt/transport/websocket/http2/Http2WsServer.java) | [Http2WsClient](src/main/java/net/neta/example/mqtt/transport/websocket/http2/Http2WsClient.java) |
| HTTP/3 在 QUIC 流上建立 WebSocket | `transport.websocket.http3` | 11889 | [Http3WsServer](src/main/java/net/neta/example/mqtt/transport/websocket/http3/Http3WsServer.java) | [Http3WsClient](src/main/java/net/neta/example/mqtt/transport/websocket/http3/Http3WsClient.java) |

### 加密传输

对比 TLS、DTLS 和 QUIC 加密通道上的发布与确认。

| 场景 | 包名后缀 | 端口 | 先运行服务端 | 再运行客户端 |
| --- | --- | --- | --- | --- |
| TCP 先解密再解码 MQTT | `tls.tcp` | 12881 | [TlsTcpServer](src/main/java/net/neta/example/mqtt/tls/tcp/TlsTcpServer.java) | [TlsTcpClient](src/main/java/net/neta/example/mqtt/tls/tcp/TlsTcpClient.java) |
| DTLS 1.2 保护 UDP 数据报 | `tls.udp` | 12882 | [DtlsServer](src/main/java/net/neta/example/mqtt/tls/udp/DtlsServer.java) | [DtlsClient](src/main/java/net/neta/example/mqtt/tls/udp/DtlsClient.java) |
| QUIC 用 ALPN 协商 `mqtt` | `tls.quic` | 12883 | [TlsQuicServer](src/main/java/net/neta/example/mqtt/tls/quic/TlsQuicServer.java) | [TlsQuicClient](src/main/java/net/neta/example/mqtt/tls/quic/TlsQuicClient.java) |
| HTTPS 用 POST 发送 `PUBLISH` | `tls.http1` | 12884 | [Https1Server](src/main/java/net/neta/example/mqtt/tls/http1/Https1Server.java) | [Https1Client](src/main/java/net/neta/example/mqtt/tls/http1/Https1Client.java) |
| 协商 `h2`，在流 1 读取 `PUBACK` | `tls.http2` | 12885 | [Https2Server](src/main/java/net/neta/example/mqtt/tls/http2/Https2Server.java) | [Https2Client](src/main/java/net/neta/example/mqtt/tls/http2/Https2Client.java) |
| 协商 `h3`，在双向流上收发 HTTP 正文 | `tls.http3` | 12886 | [Https3Server](src/main/java/net/neta/example/mqtt/tls/http3/Https3Server.java) | [Https3Client](src/main/java/net/neta/example/mqtt/tls/http3/Https3Client.java) |
| TLS 握手后升级到 WSS | `tls.websocket.http1` | 12887 | [Http1WssServer](src/main/java/net/neta/example/mqtt/tls/websocket/http1/Http1WssServer.java) | [Http1WssClient](src/main/java/net/neta/example/mqtt/tls/websocket/http1/Http1WssClient.java) |
| 协商 `h2`，在流 1 建立 WSS | `tls.websocket.http2` | 12888 | [Http2WssServer](src/main/java/net/neta/example/mqtt/tls/websocket/http2/Http2WssServer.java) | [Http2WssClient](src/main/java/net/neta/example/mqtt/tls/websocket/http2/Http2WssClient.java) |
| 协商 `h3`，用扩展 CONNECT 建立 WSS | `tls.websocket.http3` | 12889 | [Http3WssServer](src/main/java/net/neta/example/mqtt/tls/websocket/http3/Http3WssServer.java) | [Http3WssClient](src/main/java/net/neta/example/mqtt/tls/websocket/http3/Http3WssClient.java) |

## 协议版本

包名 `net.neta.example.mqtt.version`。三个客户端连接同一个服务端，对比 CONNECT 版本和 CONNACK 字节。

| 入口 | 版本 | CONNECT 协议名 | 协议级别 | CONNACK 字节 |
| --- | --- | --- | --- | --- |
| [MqttServer](src/main/java/net/neta/example/mqtt/version/MqttServer.java) | 自动识别 | 按连接解析 | — | 按版本回复 |
| [Mqtt31Client](src/main/java/net/neta/example/mqtt/version/Mqtt31Client.java) | 3.1 | MQIsdp | 3 | `20 02 00 00` |
| [Mqtt311Client](src/main/java/net/neta/example/mqtt/version/Mqtt311Client.java) | 3.1.1 | MQTT | 4 | `20 02 00 00` |
| [Mqtt5Client](src/main/java/net/neta/example/mqtt/version/Mqtt5Client.java) | 5.0 | MQTT | 5 | `20 03 00 00 00` |

## 编解码器配置

包名 `net.neta.example.mqtt.advanced.codec`。对比单向编解码、拆包和收发长度限制。

| 管线装配 | 运行服务端示例 | 运行客户端示例 | 观察重点 |
| --- | --- | --- | --- |
| `nextEncoder` | [PublishEncoderServer](src/main/java/net/neta/example/mqtt/advanced/codec/PublishEncoderServer.java) | [PublishEncoderClient](src/main/java/net/neta/example/mqtt/advanced/codec/PublishEncoderClient.java) | 只编码出站消息，对端打印原始字节 |
| `nextDecoder` | [PublishDecoderServer](src/main/java/net/neta/example/mqtt/advanced/codec/PublishDecoderServer.java) | [PublishDecoderClient](src/main/java/net/neta/example/mqtt/advanced/codec/PublishDecoderClient.java) | 只解码入站字节，得到 `t=23` |
| `setSwapRcvBuf(4)` 配合 `MqttDecoder` | [PacketBoundaryServer](src/main/java/net/neta/example/mqtt/advanced/codec/PacketBoundaryServer.java) | [PacketBoundaryClient](src/main/java/net/neta/example/mqtt/advanced/codec/PacketBoundaryClient.java) | 一次写入两条 7 字节报文，每次最多读取 4 字节，依次还原 `t=23`、`t=24` |
| `new MqttDecoder(6)` | [PacketLimitServer](src/main/java/net/neta/example/mqtt/advanced/codec/PacketLimitServer.java) | [PacketLimitClient](src/main/java/net/neta/example/mqtt/advanced/codec/PacketLimitClient.java) | 只发送 `30 05`，解码器立即报告 `PACKET_TOO_LARGE`，服务端在错误回调中关闭连接 |
| `new MqttDuplex(decoder, encoder)` | [DuplexConfigServer](src/main/java/net/neta/example/mqtt/advanced/codec/DuplexConfigServer.java) | [DuplexConfigClient](src/main/java/net/neta/example/mqtt/advanced/codec/DuplexConfigClient.java) | 入站上限为 8 字节，出站仍可发送 11 字节的回复 |

## 第三方互通

通过本地 Artemis Broker，分别由 Neta 发布或订阅温度消息。

| 对端 | Neta 发布 → Artemis → 对端接收 | 对端发布 → Artemis → Neta 接收 |
| --- | --- | --- |
| `support.paho` · Eclipse Paho | [NetaPublisher](src/main/java/net/neta/example/mqtt/support/paho/NetaPublisher.java) | [NetaSubscriber](src/main/java/net/neta/example/mqtt/support/paho/NetaSubscriber.java) |
| `support.hivemq` · HiveMQ MQTT Client | [NetaPublisher](src/main/java/net/neta/example/mqtt/support/hivemq/NetaPublisher.java) | [NetaSubscriber](src/main/java/net/neta/example/mqtt/support/hivemq/NetaSubscriber.java) |
| `support.netty` · Netty MQTT 编解码器 | [NetaPublisher](src/main/java/net/neta/example/mqtt/support/netty/NetaPublisher.java) | [NetaSubscriber](src/main/java/net/neta/example/mqtt/support/netty/NetaSubscriber.java) |
