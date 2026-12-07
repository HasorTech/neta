---
id: overview
sidebar_position: 1
title: Overview
description: Neta is an asynchronous Java AIO framework for network clients and servers.
---

Neta is a high-performance networking framework built on Java AIO. It uses event-driven protocol pipelines to build clients and servers, with decoding, routing and encoding between the transport and the application. Neta is under active development.

- **Connections** manage the transport and its lifecycle.
- **Protocol pipelines** compose encoders, decoders, and duplex handlers when the connection is initialized.
- **Applications** subscribe to inbound messages and send outbound messages through `sendData`.

The latest stable Maven coordinates are `net.hasor:neta-all:@project.lastReleaseVer@`.

Start with the [TCP Echo example](quickstart/echo_server.md), then explore [protocol pipelines](/guides/principle/pipline/about.md) and [message flow](/guides/principle/flow/about.md).
