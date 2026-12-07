---
sidebar_position: 12
title: UDT
description: 使用 Neta 建立 UDT4 连接，选择字节流或消息模式，以及与 Netty 互通。
---

## 建立 UDT 连接

UDT4 在 UDP 上提供连接、可靠传输、流量控制和拥塞控制。Neta 在 `neta-core` 的 `net.hasor.neta.channel.transport.udt` 包提供原生 UDT4 线上格式，使用 `UdtSoConfig` 选择传输方式。

服务端调用 `manager.bind(listenAddress, initializer, config)`，通过返回的 `NetListen.onAccept(...)` 获取每条连接的 `NetChannel`。客户端调用 `manager.connectAsync(serverAddress, initializer, config)`，连接建立后从 Future 取得 `NetChannel`。双方都用 `sendData(...)` 发送数据，入站数据由各自的 pipeline 接收。

## 选择收发模式

| 模式 | Neta 配置 | Pipeline 数据 |
| --- | --- | --- |
| 字节流 | `new UdtSoConfig()` | 收发 `ByteBuf`。业务需要自行划分消息边界。 |
| 消息 | 在 `UdtSoConfig` 上调用 `setMessageMode(true)` | 接收完整的 `UdtMessage`。发送时用 `UdtMessage.of(payload, ordered)` 指定顺序要求，或直接写入 `ByteBuf`，作为一条有序消息发送。 |

客户端和服务端要选择同一种模式。

## 与 Netty 互通

在 Linux x86-64、JDK 17 上，已用 Netty `netty-transport-udt 4.1.107.Final` 和 Barchart 原生 UDT 4.11 通过真实 UDP 验证。Neta 和 Netty 分别担任客户端和服务端，字节流和消息模式均完成双向收发，消息模式保留每条消息的边界。

| 需要的模式 | Netty `NioUdtProvider` | Neta |
| --- | --- | --- |
| 字节流 | 服务端用 `BYTE_ACCEPTOR`，客户端用 `BYTE_CONNECTOR` | 使用默认的 `UdtSoConfig` |
| 消息 | 服务端用 `MESSAGE_ACCEPTOR`，客户端用 `MESSAGE_CONNECTOR` | 设置 `setMessageMode(true)` |
