/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.queue;
import java.nio.charset.StandardCharsets;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;

/**
 * 跨消息读走 ABC，提交时移除第一条消息，并让第二条从 D 开始。
 *
 * <pre>{@code
 * queue [AB] [CD] -> readString   -> queue [AB] [CD]
 *                 -> markReader   -> queue [D]
 * }</pre>
 */
public class QueueCommitExample {
    public static void main(String[] args) throws Exception {
        ProtoQueue<ByteBuf> queue = new ProtoQueue<>(2);
        queue.offerMessage(ByteBuf.wrap(new byte[] { 'A', 'B' }));
        queue.offerMessage(ByteBuf.wrap(new byte[] { 'C', 'D' }));

        try (QueueByteBuf view = ByteBufUtils.queueBuffer(queue)) {
            System.out.println("视图读出=" + view.readString(3, StandardCharsets.US_ASCII));
            System.out.println("提交前 消息数=" + queue.queueSize() + "，队首字符=" + (char) queue.peekMessage().getByte(0));

            view.markReader();
            System.out.println("提交后 消息数=" + queue.queueSize() + "，队首字符=" + (char) queue.peekMessage().getByte(0));
        } finally {
            queue.clearAndRelease();
        }
    }
}
