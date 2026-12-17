/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.data.ProtoRcvQueueView;
import net.hasor.neta.channel.data.ProtoSndQueueView;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "{0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("operations")
public class ProtoQueueViewRecoveryTest {
    public static Collection<Object[]> operations() {
        return Arrays.asList(new Object[] { "take" }, new Object[] { "takeBatch" }, new Object[] { "takeArray" }, new Object[] { "skip" }, new Object[] { "discard" }, new Object[] { "discardName" }, new Object[] { "discardSendView" });
    }

    private final String operation;

    public ProtoQueueViewRecoveryTest(String operation) {
        this.operation = operation;
    }

    @Test
    public void ownedViewConsumptionNotifiesRecoveredCapacity() {
        ProtoQueueView queue = new ProtoQueueView(2);
        AtomicInteger recovered = new AtomicInteger();
        queue.onRecoveredWritable(recovered::incrementAndGet);
        assertTrue(queue.offerMessage(new Object[] { 1, 2 }));

        queue.drainToQueue("pending", 2);
        ProtoRcvQueueView<Object> view = queue.queueView("pending");
        assertEquals(0, queue.slotSize());
        assertEquals(0, recovered.get());
        switch (this.operation) {
            case "take":
                assertEquals(1, view.takeMessage());
                break;
            case "takeBatch":
                assertEquals(List.of(1), view.takeMessage(1));
                break;
            case "takeArray":
                assertArrayEquals(new Object[] { 1 }, view.takeMessageToArray(1));
                break;
            case "skip":
                view.skipMessage(1);
                break;
            case "discard":
                view.discard();
                break;
            case "discardName":
                queue.discard("pending");
                break;
            case "discardSendView":
                ProtoSndQueueView<Object> send = queue.subQueue("pending");
                send.discard();
                break;
            default:
                throw new AssertionError(this.operation);
        }

        assertTrue(queue.slotSize() > 0);
        assertEquals(1, recovered.get(), "owned-view release lost the writable notification");
        view.discard();
        assertEquals(1, recovered.get(), "already writable queue notified twice");
        queue.clearAndClose();
    }
}
