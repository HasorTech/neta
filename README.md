<h1 align="center">
  <img src="neta-doc/static/img/projects/neta.svg" width="60" height="60" align="middle" alt=""> Neta
</h1>
<p align="center"><strong>基于 Java AIO 的高性能异步网络开发框架</strong></p>
<p align="center">
  <a href="https://www.hasor.net/cn/neta/">官网</a> ·
  <a href="https://www.hasor.net/cn/neta/docs/guides/start/overview">文档</a> ·
  <a href="https://www.hasor.net/en/neta/docs/guides/start/overview">English</a> ·
  <a href="neta-example/">400+ 示例入口</a> ·
  <a href="https://www.hasor.net/cn/neta/docs/releases/latest">版本</a>
</p>

![Neta 协议栈：应用协议、安全通信、传输协议、协议管线、网络核心](neta-doc/static/docs/protocol-stack.svg)

## 核心特性

- **通道管理**　同步或异步建连、异步收发、消息与事件订阅、半关闭与优雅关闭
- **协议管线**　链式组合编解码器与[双工器](neta-doc/static/docs/duplex.svg)，编译时检查收发类型
- **路由与分区**　按首包或逐条消息选路，按键分组复用管线，各组独立维护状态和队列
- **读写背压**　接收槽位耗尽时暂停读取，释放后自动恢复。发送入口槽位耗尽时拒绝新消息，槽位释放后通知发送方
- **内存池**　堆内与直接内存、共享切片、多段组合、内存复用、引用计数与泄漏检测
- **本地通道**　Java 单向流和双向流、Unix 域套接字、子进程标准流、命名信号、输出缓存落盘
- **虚拟通道**　进程内一对多通信、同步或异步投递、批量投递、模拟丢包
- **平台兼容**　Windows（x86-64）、Linux / macOS（x86-64、ARM64）、OpenHarmony（ARM64）

## 传输协议

- **TCP**　有序字节流、输入与输出半关闭、读超时通知、保活探测、TCP_NODELAY
- **UDP**　按数据报收发、按远端地址隔离通道、远端地址过滤、按请求目的 IP 回包、空闲回收与续期、写超时重试
- **UDT**　字节流与消息模式、有序与无序交付、消息有效期、双端主动连接（Rendezvous）、自定义拥塞控制
- **QUIC v1**、**QUIC v2**
  - 数据传输：单向流与双向流、不可靠数据报（DATAGRAM）
  - 多路复用：每流独立管线、流优先级、流级与连接级流控
  - 连接管理：0-RTT 早期数据、连接迁移
  - 遵循规范：[RFC 9000](https://www.rfc-editor.org/rfc/rfc9000.html) / [RFC 9369](https://www.rfc-editor.org/rfc/rfc9369.html)
- **SCTP**　单关联多流、有序与无序交付、载荷协议标识（PPID）、大消息分段读取、关联状态与对端地址变更通知

## 安全协议

- **支持的协议**　SSLv3、TLS 1.0 / 1.1 / 1.2 / 1.3、DTLS 1.0 / 1.2 / 1.3
  - TCP / SCTP / UDT 使用 TLS、UDP 使用 DTLS、QUIC 使用 TLS 1.3
- **加密引擎**　JSSE、OpenSSL（自动下优先使用 OpenSSL）、wolfJSSE（DTLS 1.3，需单独配置）
- **握手协商**　协议版本、密码套件、ALPN 应用协议选择
- **身份认证**　单向认证、双向认证、证书链校验、客户端证书（可选或必需）
- **域名处理**　服务端按 SNI 选择证书，客户端按 SAN 校验目标域名
- **证书配置**　JKS、PEM、直接传入 X.509 证书链与私钥
- **连接控制**　TLS 1.2 主动重协商。OpenSSL 还支持 DTLS 1.2 主动重协商和 TLS 1.3 主动密钥更新
- **数据报处理**　DTLS 保留数据报边界，支持握手报文重传
- **事件通知**　握手开始、握手完成、关闭通知（`close_notify`）

## 应用协议

- **HTTP/1.0**、**HTTP/1.1**、**HTTP/2**、**HTTP/3**
  - HTTP/2 接入方式：h2c、Prior Knowledge、ALPN
  - 压缩算法：HPACK、QPACK、Gzip、Deflate
  - 消息处理：流式收发、消息聚合、Chunked、Trailers
  - 内容处理：Multipart 表单、Cookie、文件上传、文件下载
  - 遵循规范：[RFC 1945](https://www.rfc-editor.org/rfc/rfc1945.html) / [RFC 7540](https://www.rfc-editor.org/rfc/rfc7540.html) /
              [RFC 7541](https://www.rfc-editor.org/rfc/rfc7541.html) / [RFC 9112](https://www.rfc-editor.org/rfc/rfc9112.html) /
              [RFC 9113](https://www.rfc-editor.org/rfc/rfc9113.html) / [RFC 9114](https://www.rfc-editor.org/rfc/rfc9114.html) /
              [RFC 9204](https://www.rfc-editor.org/rfc/rfc9204.html) / [RFC 6265](https://www.rfc-editor.org/rfc/rfc6265.html) /
              [RFC 6266](https://www.rfc-editor.org/rfc/rfc6266.html) / [RFC 7578](https://www.rfc-editor.org/rfc/rfc7578.html) /
              [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html)
- **WebSocket**（WS / WSS）
  - 协议版本：V0、V7、V8、V13
  - 接入方式：HTTP/1.1、HTTP/2、HTTP/3
  - 握手处理：自动握手、握手授权、子协议协商、扩展协商
  - 压缩扩展：permessage-deflate、deflate-frame、x-webkit-deflate-frame
  - 消息处理：文本与二进制消息、逐帧收发、分片聚合、帧与消息大小限制
  - 连接控制：Ping / Pong、关闭握手
  - 遵循规范：[RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html) / [RFC 7692](https://www.rfc-editor.org/rfc/rfc7692.html) /
              [RFC 8441](https://www.rfc-editor.org/rfc/rfc8441.html) / [RFC 9220](https://www.rfc-editor.org/rfc/rfc9220.html)
- **MQTT 3.1**、**MQTT 3.1.1**、**MQTT 5.0**
  - 接入方式：TCP、UDP、SCTP、UDT、QUIC、HTTP/1.1、HTTP/2、HTTP/3、WebSocket
  - 安全传输：TLS、DTLS、HTTPS、WSS
  - 报文编解码：根据 CONNECT 识别协议版本、报文大小限制、UTF-8 校验
  - 连接控制：连接与断开、心跳请求与响应、遗嘱消息配置
  - 发布订阅：QoS 0/1/2 发布报文、QoS 1/2 确认报文、保留消息标志、订阅与取消订阅、主题通配符
  - MQTT 5.0：原因码、用户属性、主题别名、订阅标识符、共享订阅过滤器、增强认证报文
  - 生态兼容：Mosquitto、EMQX、Eclipse Paho、HiveMQ MQTT Client、Netty
  - 遵循规范：[MQTT 3.1](https://public.dhe.ibm.com/software/dw/webservices/ws-mqtt/mqtt-v3r1.html) /
              [OASIS MQTT 3.1.1](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html) /
              [OASIS MQTT 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/mqtt-v5.0.html) /
              [ISO/IEC 20922:2016](https://www.iso.org/standard/69466.html)
- **NTPv3**、**NTPv4**
  - 接入方式：UDP（默认端口 123）
  - 时间报文：客户端请求、服务端响应、对称主动与被动模式、广播模式
  - 时间戳：参考时间、请求发起时间、接收时间、发送时间
  - 控制报文（Mode 6）：操作码、序列号、状态码、关联 ID、分片标志与偏移量
  - NTPv4 扩展字段：类型、长度、字段值、4 字节对齐
  - 报文规范：[RFC 1305](https://www.rfc-editor.org/rfc/rfc1305.html) / [RFC 5905](https://www.rfc-editor.org/rfc/rfc5905.html) /
              [RFC 7822](https://www.rfc-editor.org/rfc/rfc7822.html) / [RFC 9327](https://www.rfc-editor.org/rfc/rfc9327.html)

## Demo、HTTP 服务

```xml
<dependency>
    <groupId>net.hasor</groupId>
    <artifactId>neta-all</artifactId>
    <version>2.0.0</version>
</dependency>
```

用 `HttpBoot` 装配 HTTP/1.1 管线，在 `subscribe` 中接收完整请求并回复 `Hello, Neta!`。

```java
import java.net.InetSocketAddress;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import static java.nio.charset.StandardCharsets.UTF_8;

public class HelloServer {
    public static void main(String[] args) throws Exception {
        try (NetManager neta = new NetManager()) {
            // HTTP 消息
            neta.subscribe(PlayLoad::isInbound, payload -> {
                if (payload.getData() instanceof FullHttpRequest request) {
                    try {
                        var channel = (NetChannel) payload.getSource();
                        channel.sendData(hello(request));
                    } finally {
                        request.release();
                    }
                }
            });

            // 管线
            var pipeline = HttpBoot.server().http1().onHttp(ctx -> {
                ctx.nextDuplex(new HttpServerDuplexAggregator());
            }).build();
            neta.bind(new InetSocketAddress("127.0.0.1", 8080), pipeline, TcpProvider.newConfig());
            System.in.read();
        }
    }

    private static FullHttpResponse hello(FullHttpRequest request) {
        byte[] body = "Hello, Neta!".getBytes(UTF_8);
        var response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ByteBuf.wrap(body));
        response.setHeader(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=utf-8");
        response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
        return response;
    }
}
```

启动 `HelloServer`，在另一个终端发起请求。回到服务端按回车退出。

```text
$ curl http://127.0.0.1:8080/
Hello, Neta!
```
