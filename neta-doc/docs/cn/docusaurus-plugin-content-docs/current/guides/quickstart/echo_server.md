---
sidebar_position: 2
title: TCP Echo 服务
description: 运行 Neta 的 TCP Echo 示例，观察协议管线和消息订阅。
---

仓库中的 [AioEchoServer](https://gitee.com/hasortech/neta/blob/dev/neta-example/telnetEcho/src/main/java/com/example/demo/AioEchoServer.java) 演示如何接收一行文本并发回给客户端。可在 IDE 中以 `neta-core` 为依赖运行示例的 `main` 方法。

1. 服务通过 `NetManager` 监听 TCP 的 5567 端口。
2. 协议管线用 `LineBasedFrameHandler` 拆分文本行，再由 `StringHandler` 在字节和字符串间转换。
3. 应用订阅入站消息，通过 `NetChannel.sendData` 回写 `echo ` 和收到的文本。

在本机用 `telnet 127.0.0.1 5567` 连接。输入 `hello` 并回车，服务会返回 `echo hello`。在服务端控制台按回车可以结束示例。

更多管线细节见[协议管线](../principle/pipline/about.md)。
