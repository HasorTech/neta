/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.ai;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.codec.ai.mcp.McpDecoder;
import net.hasor.neta.codec.ai.mcp.McpEncoder;

public class McpExample {
    public static void main(String[] args) {
        var message = new McpDecoder().decode("""
                {"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","x-trace":"abc"}}
                """);
        System.out.println(message.getParams().get("name"));

        var bytes = new McpEncoder().encode(message);
        try {
            System.out.print(bytes.readString(bytes.readableBytes(), StandardCharsets.UTF_8));
        } finally {
            bytes.release();
        }
    }
}
