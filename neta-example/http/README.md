# HTTP 示例

包名前缀 `net.neta.example.http`。每个入口自带对端，分别展示 Neta 作为服务端或客户端的用法。

| 场景                                      | 先看什么                                                    | 入口数 |
|-------------------------------------------|-------------------------------------------------------------|--------|
| [基础请求和响应](#基础请求和响应)         | 从 HTTP/1.1 回显开始，再比较 HTTP/2 直连、h2c 升级和 HTTP/3 | 13     |
| [服务器推送事件](#服务器推送事件)         | 订阅事件流，逐条接收消息                                    | 3      |
| [WebSocket](#websocket)                   | 比较连接升级与单条流上的扩展 CONNECT                        | 7      |
| [WebSocket 高级用法](#websocket-高级用法) | 子协议协商、分支选路与握手授权                              | 3      |
| [高阶消息处理](#高阶消息处理)             | 对照流式读取与聚合，处理表单、Cookie 和文件                 | 7      |

## 基础请求和响应

用 `GET /hello` 对比不同 HTTP 版本的请求与响应，预期返回 `200 hello`。

| 包名后缀            | 运行类                                                                                          | 自动启动的对端                                                                                  | 观察重点                                                       |
|---------------------|-------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------|----------------------------------------------------------------|
| `basic.http1.plain` | [PlainHttp1Server](src/main/java/net/neta/example/http/basic/http1/plain/PlainHttp1Server.java) | OkHttp                                                                                          | 接收完整的 HTTP/1.1 请求并回复 hello                           |
| `basic.http1.plain` | [PlainHttp1Client](src/main/java/net/neta/example/http/basic/http1/plain/PlainHttp1Client.java) | 嵌入式 Tomcat                                                                                   | 发出 GET 请求并读取完整响应                                    |
| `basic.http1.tls`   | [TlsHttp1Server](src/main/java/net/neta/example/http/basic/http1/tls/TlsHttp1Server.java)       | OkHttp                                                                                          | 通过 HTTPS 接收 HTTP/1.1 请求                                  |
| `basic.http1.tls`   | [TlsHttp1Client](src/main/java/net/neta/example/http/basic/http1/tls/TlsHttp1Client.java)       | 嵌入式 Tomcat                                                                                   | 通过 HTTPS 获取 Tomcat 的响应                                  |
| `basic.http2.plain` | [PlainHttp2Server](src/main/java/net/neta/example/http/basic/http2/plain/PlainHttp2Server.java) | OkHttp                                                                                          | 直接接收 HTTP/2 前言，沿请求的流 ID 回复                       |
| `basic.http2.plain` | [PlainHttp2Client](src/main/java/net/neta/example/http/basic/http2/plain/PlainHttp2Client.java) | 嵌入式 Tomcat                                                                                   | 跳过 HTTP/1.1 升级，直接在流 1 发送请求                        |
| `basic.http2.tls`   | [TlsHttp2Server](src/main/java/net/neta/example/http/basic/http2/tls/TlsHttp2Server.java)       | OkHttp                                                                                          | 通过 ALPN 协商 `h2`，按请求的流 ID 回复                        |
| `basic.http2.tls`   | [TlsHttp2Client](src/main/java/net/neta/example/http/basic/http2/tls/TlsHttp2Client.java)       | 嵌入式 Tomcat                                                                                   | 通过 ALPN 协商 `h2`，在流 1 发起请求                           |
| `basic.http2.h2c`   | [H2cUpgradeServer](src/main/java/net/neta/example/http/basic/http2/h2c/H2cUpgradeServer.java)   | JDK HttpClient                                                                                  | 接受 JDK 客户端的 HTTP/1.1 Upgrade，验证响应使用 HTTP/2        |
| `basic.http2.h2c`   | [H2cUpgradeClient](src/main/java/net/neta/example/http/basic/http2/h2c/H2cUpgradeClient.java)   | 嵌入式 Tomcat                                                                                   | 收到 `101` 后切换到 HTTP/2，读取流 1 的响应，再发送流 3 的请求 |
| `basic.http3.plain` | [PlainHttp3Client](src/main/java/net/neta/example/http/basic/http3/plain/PlainHttp3Client.java) | [PlainHttp3Server](src/main/java/net/neta/example/http/basic/http3/plain/PlainHttp3Server.java) | 通过 Neta 私有明文 QUIC 双向流收发请求和响应                   |
| `basic.http3.tls`   | [TlsHttp3Server](src/main/java/net/neta/example/http/basic/http3/tls/TlsHttp3Server.java)       | Jetty                                                                                           | 协商 `h3`，在请求流上聚合 Jetty 发来的请求并回复               |
| `basic.http3.tls`   | [TlsHttp3Client](src/main/java/net/neta/example/http/basic/http3/tls/TlsHttp3Client.java)       | Jetty                                                                                           | 协商 `h3`，打开双向流请求 Jetty                                |

## 服务器推送事件

客户端发起一次 HTTP 请求，服务端在同一响应中连续发送 SSE 事件。

| 包名后缀 | 运行类                                                                        | 自动启动的对端 | 观察重点                                     |
|----------|-------------------------------------------------------------------------------|----------------|----------------------------------------------|
| `sse`    | [SseServer](src/main/java/net/neta/example/http/sse/SseServer.java)           | OkHttp         | 同一端口向 HTTP/1.1 和 HTTP/2 客户端推送进度 |
| `sse`    | [SseClient](src/main/java/net/neta/example/http/sse/SseClient.java)           | JDK HttpServer | 忽略心跳，将多行 `data` 合并为一条事件       |
| `sse`    | [Http3SseServer](src/main/java/net/neta/example/http/sse/Http3SseServer.java) | Jetty          | 在 HTTP/3 请求流上发送两条事件并结束响应     |

## WebSocket

发送 `ping` 并接收回显。HTTP/2 和 HTTP/3 还会在另一条流上并行处理普通请求。

| 包名后缀                | 运行类                                                                                                                | 自动启动的对端                                                                                                        | 观察重点                                                   |
|-------------------------|-----------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------|
| `websocket.http1.plain` | [PlainHttp1WebSocketServer](src/main/java/net/neta/example/http/websocket/http1/plain/PlainHttp1WebSocketServer.java) | OkHttp                                                                                                                | HTTP/1.1 Upgrade 后切换到 WebSocket                        |
| `websocket.http1.tls`   | [TlsHttp1WebSocketServer](src/main/java/net/neta/example/http/websocket/http1/tls/TlsHttp1WebSocketServer.java)       | OkHttp                                                                                                                | TLS 握手后升级为 WSS                                       |
| `websocket.http2.plain` | [PlainHttp2WebSocketClient](src/main/java/net/neta/example/http/websocket/http2/plain/PlainHttp2WebSocketClient.java) | [PlainHttp2WebSocketServer](src/main/java/net/neta/example/http/websocket/http2/plain/PlainHttp2WebSocketServer.java) | 明文直连，在单条流上建立 WebSocket                         |
| `websocket.http2.tls`   | [TlsHttp2WebSocketClient](src/main/java/net/neta/example/http/websocket/http2/tls/TlsHttp2WebSocketClient.java)       | [TlsHttp2WebSocketServer](src/main/java/net/neta/example/http/websocket/http2/tls/TlsHttp2WebSocketServer.java)       | 协商 `h2` 后在一条请求流上执行 Extended CONNECT            |
| `websocket.h2c`         | [H2cWebSocketClient](src/main/java/net/neta/example/http/websocket/h2c/H2cWebSocketClient.java)                       | [H2cWebSocketServer](src/main/java/net/neta/example/http/websocket/h2c/H2cWebSocketServer.java)                       | 从 HTTP/1.1 升级到 HTTP/2，再在新流上执行 Extended CONNECT |
| `websocket.http3.plain` | [PlainHttp3WebSocketClient](src/main/java/net/neta/example/http/websocket/http3/plain/PlainHttp3WebSocketClient.java) | [PlainHttp3WebSocketServer](src/main/java/net/neta/example/http/websocket/http3/plain/PlainHttp3WebSocketServer.java) | Neta 私有明文 QUIC 上的 HTTP/3 Extended CONNECT            |
| `websocket.http3.tls`   | [TlsHttp3WebSocketClient](src/main/java/net/neta/example/http/websocket/http3/tls/TlsHttp3WebSocketClient.java)       | [TlsHttp3WebSocketServer](src/main/java/net/neta/example/http/websocket/http3/tls/TlsHttp3WebSocketServer.java)       | 协商 `h3`，在 QUIC 请求流上建立 WebSocket                  |

## WebSocket 高级用法

在 `websocket.advanced.subprotocol` 包中，用 JDK WebSocket 客户端连接 Neta 服务端，观察握手结果如何决定消息的处理方式。

| 场景     | 运行类                                                                                                                             | 观察重点                                                        |
|----------|------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------|
| 自动协商 | [SubProtocolExample](src/main/java/net/neta/example/http/websocket/advanced/subprotocol/SubProtocolExample.java)                   | 客户端先列出 `chat.v1`，服务端按自己的优先级选中 `chat.v2`      |
| 分支选路 | [SubProtocolRouteExample](src/main/java/net/neta/example/http/websocket/advanced/subprotocol/SubProtocolRouteExample.java)         | 同一地址收到 `ping`，`chat` 回复 `Alice: ping`，`echo` 原样返回 |
| 握手授权 | [SubProtocolAuthorizeExample](src/main/java/net/neta/example/http/websocket/advanced/subprotocol/SubProtocolAuthorizeExample.java) | 为 `/chat` 指定子协议 `chat`，对 `/admin` 返回 HTTP 403         |

## 高阶消息处理

用 HTTP/1.1 对比流式读取与聚合，演示表单、Cookie 和文件收发。

| 包名后缀                | 运行类                                                                                                             | 自动启动的对端 | 观察重点                                                                |
|-------------------------|--------------------------------------------------------------------------------------------------------------------|----------------|-------------------------------------------------------------------------|
| `advanced.objectstream` | [HttpObjectStreamServer](src/main/java/net/neta/example/http/advanced/objectstream/HttpObjectStreamServer.java)    | OkHttp         | 依次读取请求行、请求头和正文片段，处理 `LastHttpContent` 携带的数据     |
| `advanced.aggregation`  | [RequestAggregationServer](src/main/java/net/neta/example/http/advanced/aggregation/RequestAggregationServer.java) | OkHttp         | 将分段正文聚合为一个完整请求                                            |
| `advanced.form`         | [UrlEncodedFormServer](src/main/java/net/neta/example/http/advanced/form/UrlEncodedFormServer.java)                | OkHttp         | 按字段解码 URL 编码表单，还原中文和包含 `+`、`&` 的值                   |
| `advanced.cookie`       | [CookieRoundTripServer](src/main/java/net/neta/example/http/advanced/cookie/CookieRoundTripServer.java)            | OkHttp         | 第一次响应通过 `Set-Cookie` 设置主题，第二次请求用 `Cookie` 带回主题    |
| `advanced.upload`       | [FileUploadServer](src/main/java/net/neta/example/http/advanced/upload/FileUploadServer.java)                      | OkHttp         | 用 `MultipartDecoder` 从 `multipart/form-data` 中读取文件名、大小和内容 |
| `advanced.download`     | [FileDownloadServer](src/main/java/net/neta/example/http/advanced/download/FileDownloadServer.java)                | OkHttp         | 用 `Content-Disposition` 指定附件文件名，将文件作为响应正文发送         |
| `advanced.download`     | [FileDownloadClient](src/main/java/net/neta/example/http/advanced/download/FileDownloadClient.java)                | 嵌入式 Tomcat  | 将每个 `HttpContent` 写入临时文件，收到最后一段后打印文件大小并清理文件 |
