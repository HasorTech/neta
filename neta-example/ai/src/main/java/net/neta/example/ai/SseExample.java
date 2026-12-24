/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.ai;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesDecoder;
import net.hasor.neta.codec.ai.openresponses.OpenResponsesEncoder;
import net.hasor.neta.codec.http.sse.SseEvent;

public class SseExample {
    public static void main(String[] args) {
        var event = new SseEvent("7", "delta", "{\"type\":\"vendor.text\",\"delta\":\"你好\"}", null);
        var message = new OpenResponsesDecoder().decode(event);
        System.out.println(message.get("delta"));

        var copy = new OpenResponsesEncoder().encodeEvent(message);
        System.out.println(copy.getId() + " " + copy.getEvent() + " " + copy.getData());
    }
}
