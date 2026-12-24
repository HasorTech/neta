# AI 消息编解码

- [McpExample](src/main/java/net/neta/example/ai/McpExample.java) 从 MCP 请求参数中读取工具名，重新编码时保留扩展字段。
- [SseExample](src/main/java/net/neta/example/ai/SseExample.java) 分别读取 SSE 事件名和 Open Responses 消息字段。

## 消息格式

- MCP、Agent Client Protocol 默认使用 JSON Lines。
- A2A、Agent Communication Protocol、AG-UI、Open Responses 默认使用 JSON。
- HTTP 正文压缩由 HTTP 管线处理。A2A 的 gRPC 消息默认不压缩，按方向选用 `GrpcEncoding.GZIP` 或 `GrpcEncoding.DEFLATE`。

## 解码异常

直接调用 `decode(...)` 时，格式错误或消息超限会抛出 `CodecException`。通道管线通过 `subscribeEvent` 报告异常，按消息边界恢复解码。

- JSON Lines 跳过当前行，从下一个换行符之后继续。
- JSON 跳过当前正文的剩余分片，以 `ByteBuf.last(...)` 标记正文结束。
- SSE 跳过当前数据事件，继续处理下一个事件。
