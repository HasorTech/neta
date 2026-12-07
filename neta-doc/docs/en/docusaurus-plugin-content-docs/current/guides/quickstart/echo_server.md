---
sidebar_position: 2
title: TCP Echo server
description: Run Neta’s TCP Echo example and see how its pipeline handles incoming messages.
---

The repository’s [AioEchoServer](https://gitee.com/hasortech/neta/blob/dev/neta-example/telnetEcho/src/main/java/com/example/demo/AioEchoServer.java) receives one line of text and sends it back to the client. In your IDE, run its `main` method with `neta-core` on the classpath.

1. `NetManager` listens on TCP port 5567.
2. `LineBasedFrameHandler` splits the input into lines, and `StringHandler` converts between bytes and strings.
3. The application subscribes to inbound messages and replies through `NetChannel.sendData` with `echo ` followed by the text it received.

Connect locally with `telnet 127.0.0.1 5567`. Type `hello` and press Enter. The server returns `echo hello`. Press Enter in the server console to exit the example.

See [Protocol pipelines](/guides/principle/pipline/about.md) for more details.
