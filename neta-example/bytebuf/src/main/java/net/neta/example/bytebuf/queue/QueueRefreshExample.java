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
 * 换行符分两次入队，调用 refresh 让已有视图看见后到的数据。
 *
 * <pre>{@code
 * queue [A CR]      -> view [A CR]
 * queue [A CR] [LF] -> view [A CR] -> refresh -> [A CR LF]
 * }</pre>
 */
public class QueueRefreshExample {
    public static void main(String[] args) throws Exception {
        ProtoQueue<ByteBuf> queue = new ProtoQueue<>(2);
        queue.offerMessage(ByteBuf.wrap(new byte[] { 'A', '\r' }));
        try (QueueByteBuf view = ByteBufUtils.queueBuffer(queue)) {
            queue.offerMessage(ByteBuf.wrap(new byte[] { '\n' }));
            System.out.println("刷新前 组件数=" + view.numComponents() + "，有完整行=" + view.hasLine());

            view.refresh();
            System.out.println("刷新后 组件数=" + view.numComponents() + "，读到=" + view.readLine(StandardCharsets.US_ASCII));
            view.markReader();
        } finally {
            // 视图只借用队列中的数据，未消费的消息仍由队列释放。
            queue.clearAndRelease();
        }
    }
}
