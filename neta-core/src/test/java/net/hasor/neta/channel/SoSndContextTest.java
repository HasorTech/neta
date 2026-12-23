/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Tests for {@link SoSndContext} queue operations.
 * @author test
 */
public class SoSndContextTest {
    @RegisterExtension
    public final SoSndTestResources resources = new SoSndTestResources();

    private SoSndData createData(byte... bytes) {
        ByteBuf[] bufs = new ByteBuf[] { ByteBuf.wrap(bytes) };
        return this.resources.create(bytes.length, bufs);
    }

    @Test
    public void initiallyEmpty() {
        SoSndContext ctx = new SoSndContext();
        assert ctx.isEmpty();
        assert ctx.popData() == null;
        assert ctx.peekData() == null;
    }

    @Test
    public void offerAndPop() {
        SoSndContext ctx = new SoSndContext();
        SoSndData d1 = createData((byte) 1, (byte) 2);
        SoSndData d2 = createData((byte) 3);

        ctx.offer(d1);
        ctx.offer(d2);
        assert !ctx.isEmpty();

        SoSndData popped1 = ctx.popData();
        assert popped1 == d1;

        SoSndData popped2 = ctx.popData();
        assert popped2 == d2;

        assert ctx.isEmpty();
        assert ctx.popData() == null;
        popped1.failed(new SoUnfinishedSndException("popped test data was not transmitted"));
        popped2.failed(new SoUnfinishedSndException("popped test data was not transmitted"));
        org.junit.jupiter.api.Assertions.assertFalse(ctx.hasPendingData());
    }

    @Test
    public void peekDoesNotRemove() {
        SoSndContext ctx = new SoSndContext();
        SoSndData d = createData((byte) 1);
        ctx.offer(d);

        SoSndData peeked = ctx.peekData();
        assert peeked == d;
        assert !ctx.isEmpty();

        peeked = ctx.peekData();
        assert peeked == d;
        ctx.purge(null);
        org.junit.jupiter.api.Assertions.assertFalse(ctx.hasPendingData());
    }

    @Test
    public void purge_failsAllPending() {
        SoSndContext ctx = new SoSndContext();
        BasicFuture<NetChannel> f1 = new BasicFuture<>();
        BasicFuture<NetChannel> f2 = new BasicFuture<>();

        ctx.offer(new SoSndData(1, new ByteBuf[] { ByteBuf.wrap(new byte[] { 1 }) }, f1, null));
        ctx.offer(new SoSndData(1, new ByteBuf[] { ByteBuf.wrap(new byte[] { 2 }) }, f2, null));

        RuntimeException err = new RuntimeException("test purge");
        ctx.purge(err);

        assert ctx.isEmpty();
        assert ctx.popData() == null;
    }

    @Test
    public void purge_alreadyEmpty() {
        SoSndContext ctx = new SoSndContext();
        ctx.purge(new RuntimeException("nothing to purge"));
        assert ctx.isEmpty();
    }

    @Test
    public void purge_withoutCauseStillFailsPendingSends() {
        SoSndContext context = new SoSndContext();
        BasicFuture<NetChannel> result = new BasicFuture<>();
        ByteBuf source = ByteBuf.wrap(new byte[] { 1 });
        context.offer(new SoSndData(1, new Object[] { source }, result, null));
        context.purge(null);

        org.junit.jupiter.api.Assertions.assertTrue(result.isDone());
        Assertions.assertInstanceOf(SoUnfinishedSndException.class, result.getCause());
        org.junit.jupiter.api.Assertions.assertTrue(source.isFree());
        org.junit.jupiter.api.Assertions.assertTrue(context.isEmpty());
        org.junit.jupiter.api.Assertions.assertFalse(context.hasPendingData());
    }

    @Test
    public void dequeuingDoesNotCompleteAnAdmittedSend() {
        SoSndContext context = new SoSndContext();
        SoSndData data = createData((byte) 1);
        context.offer(data);

        org.junit.jupiter.api.Assertions.assertSame(data, context.popData());
        org.junit.jupiter.api.Assertions.assertTrue(context.isEmpty());
        org.junit.jupiter.api.Assertions.assertTrue(context.hasPendingData());
        data.completed();
        org.junit.jupiter.api.Assertions.assertFalse(context.hasPendingData());
        data.completed();
        data.failed(new IllegalStateException("late failure"));
        org.junit.jupiter.api.Assertions.assertFalse(context.hasPendingData());
    }

    @Test
    public void purgingQueuedDataDoesNotForgetADequeuedSend() {
        SoSndContext context = new SoSndContext();
        SoSndData active = createData((byte) 1);
        context.offer(active);
        context.offer(createData((byte) 2));
        org.junit.jupiter.api.Assertions.assertSame(active, context.popData());
        context.purge(null);

        org.junit.jupiter.api.Assertions.assertTrue(context.isEmpty());
        org.junit.jupiter.api.Assertions.assertTrue(context.hasPendingData());
        active.failed(new IllegalStateException("delivery failed"));
        org.junit.jupiter.api.Assertions.assertFalse(context.hasPendingData());
    }

    @Test
    public void fifoOrder() {
        SoSndContext ctx = new SoSndContext();
        SoSndData d1 = createData((byte) 1);
        SoSndData d2 = createData((byte) 2);
        SoSndData d3 = createData((byte) 3);

        ctx.offer(d1);
        ctx.offer(d2);
        ctx.offer(d3);

        assert ctx.popData() == d1;
        assert ctx.popData() == d2;
        assert ctx.popData() == d3;
        assert ctx.isEmpty();
        d1.failed(new SoUnfinishedSndException("popped test data was not transmitted"));
        d2.failed(new SoUnfinishedSndException("popped test data was not transmitted"));
        d3.failed(new SoUnfinishedSndException("popped test data was not transmitted"));
        org.junit.jupiter.api.Assertions.assertFalse(ctx.hasPendingData());
    }

    @Test
    void enqueueDuringWriterHandoff() {
        var queue = new SoSndContext();
        Assertions.assertFalse(queue.tryStartWrite());
        var first = createData((byte) 1);
        queue.offer(first);
        Assertions.assertTrue(queue.tryStartWrite());
        queue.completeHead(first);
        var second = createData((byte) 2);
        queue.offer(second);
        Assertions.assertFalse(queue.tryStartWrite());
        Assertions.assertTrue(queue.finishWrite());
        Assertions.assertTrue(queue.tryStartWrite());
        queue.completeHead(second);
        Assertions.assertFalse(queue.finishWrite());
        Assertions.assertFalse(queue.isWriting());
    }
}
