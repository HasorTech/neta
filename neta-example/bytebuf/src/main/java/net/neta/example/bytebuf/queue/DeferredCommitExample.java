/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.neta.example.bytebuf.queue;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.bytebuf.QueueByteBuf;
import net.hasor.neta.channel.data.ProtoQueue;

/**
 * 第一行已确认，第二行需要重读。先在视图上设置回退点，最后统一消费队列。
 *
 * <pre>{@code
 * [A LF] [B LF] -> read A -> markReaderDeferred
 *               -> read B -> resetReader -> read B
 *               -> markReader            -> []
 * }</pre>
 */
public class DeferredCommitExample {
    public static void main(String[] args) throws Exception {
        ProtoQueue<ByteBuf> queue = new ProtoQueue<>(2);
        queue.offerMessage(ByteBuf.wrap(new byte[] { 'A', '\n' }));
        queue.offerMessage(ByteBuf.wrap(new byte[] { 'B', '\n' }));

        try (QueueByteBuf view = ByteBufUtils.queueBuffer(queue)) {
            System.out.println("第一行=" + view.readLine());
            view.markReaderDeferred();
            System.out.println("暂缓出队，消息数=" + queue.queueSize());

            System.out.println("试读=" + view.readLine());
            view.resetReader();
            System.out.println("重读=" + view.readLine());

            view.markReader();
            System.out.println("统一提交，消息数=" + queue.queueSize());
        } finally {
            queue.clearAndRelease();
        }
    }
}
