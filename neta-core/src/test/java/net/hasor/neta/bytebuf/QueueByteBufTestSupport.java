/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.channel.data.ProtoQueue;
import org.junit.jupiter.api.AfterEach;

abstract class QueueByteBufTestSupport {
    private final List<ProtoQueue<ByteBuf>> queues = new ArrayList<>();

    @AfterEach
    public void releaseQueues() {
        // QueueByteBuf borrows its components; the test owns the underlying queues.
        for (ProtoQueue<ByteBuf> queue : this.queues) {
            queue.clearAndRelease();
        }
    }

    final ProtoQueue<ByteBuf> newQueue() {
        ProtoQueue<ByteBuf> queue = new ProtoQueue<>(-1);
        this.queues.add(queue);
        return queue;
    }

    final void offer(ProtoQueue<ByteBuf> queue, byte[] data) {
        queue.offerMessage(ByteBuf.wrap(data));
    }

    final void offer(ProtoQueue<ByteBuf> queue, String text) {
        offer(queue, text.getBytes(StandardCharsets.UTF_8));
    }
}
