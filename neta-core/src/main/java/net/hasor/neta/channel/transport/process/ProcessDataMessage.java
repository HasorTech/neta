/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
import java.util.Objects;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufHolder;

/** Owns a single chunk, without implying a line or a record boundary. */
public final class ProcessDataMessage implements ProcessMessage, ByteBufHolder {
    private final ProcessMessageType type;
    private final ByteBuf            content;

    public ProcessDataMessage(ByteBuf content) {
        this(ProcessMessageType.STDIN, content);
    }

    ProcessDataMessage(ProcessMessageType type, ByteBuf content) {
        this.type = type;
        this.content = Objects.requireNonNull(content, "content");
    }

    @Override
    public ProcessMessageType getType() {
        return this.type;
    }

    @Override
    public ByteBuf content() {
        return this.content;
    }

    @Override
    public void release() {
        this.content.release();
    }
}
