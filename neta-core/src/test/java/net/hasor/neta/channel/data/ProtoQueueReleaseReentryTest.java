/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.data;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.function.Release;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "operation={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("operations")
public class ProtoQueueReleaseReentryTest {
    public static Collection<Object[]> operations() {
        return Arrays.asList(new Object[] { "main-skip" }, new Object[] { "main-clear" }, new Object[] { "view-skip" }, new Object[] { "view-discard" });
    }

    private final String operation;

    public ProtoQueueReleaseReentryTest(String operation) {
        this.operation = operation;
    }

    @Test
    public void releaseCanClearOwnerWithoutRepeatingOrLosingCleanup() {
        exercise(true, false);
    }

    @Test
    public void returningReleasePreservesCleanupAndCapacity() {
        exercise(false, false);
    }

    @Test
    public void throwingReleaseDoesNotPreventSiblingCleanup() {
        exercise(false, true);
    }

    @Test
    public void callbackCanUseSpareCapacityAndReattachTheViewKey() {
        verifyReplacement(1);
    }

    @Test
    public void bulkCleanupDoesNotReleaseCallbackAdmissions() {
        verifyReplacement(3);
    }

    private void verifyReplacement(int count) {
        ProtoQueue<Release> queue = new ProtoQueue<>(count + 1);
        AtomicInteger releases = new AtomicInteger();
        AtomicInteger replacementReleases = new AtomicInteger();
        AtomicInteger callbackSlots = new AtomicInteger(-1);
        AtomicBoolean accepted = new AtomicBoolean();
        queue.offerMessage(() -> {
            releases.incrementAndGet();
            callbackSlots.set(queue.slotSize());
            queue.clearAndRelease();
            accepted.set(queue.subQueue("stream").offerMessage(replacementReleases::incrementAndGet));
        });
        for (int i = 1; i < count; i++)
            queue.offerMessage(releases::incrementAndGet);
        ProtoRcvQueueView<Release> view = null;
        if (this.operation.startsWith("view-")) {
            queue.drainToQueue("stream", count);
            view = queue.queueView("stream");
        }
        try {
            switch (this.operation) {
                case "main-skip":
                    queue.skipMessage(count);
                    break;
                case "main-clear":
                    queue.clearAndRelease();
                    break;
                case "view-skip":
                    view.skipMessage(count);
                    break;
                case "view-discard":
                    view.discard();
                    break;
                default:
                    throw new AssertionError(this.operation);
            }
            assertEquals(1, callbackSlots.get());
            assertTrue(accepted.get());
            assertEquals(count, releases.get());
            assertEquals(0, replacementReleases.get());
            assertEquals(count, queue.slotSize());
            if (view != null) {
                view.discard();
            }

            assertEquals(1, queue.queueView("stream").queueSize());
            assertEquals(0, replacementReleases.get());
        } finally {
            queue.clearAndRelease();
        }

        assertEquals(1, replacementReleases.get());
        assertEquals(count + 1, queue.slotSize());
    }

    @Test
    public void ownerClearDetachesAllViewIdentitiesBeforeCallingUserCode() {
        ProtoQueue<Release> queue = new ProtoQueue<>(4);
        AtomicInteger oldReleases = new AtomicInteger();
        AtomicInteger replacementReleases = new AtomicInteger();
        AtomicBoolean emptyDuringCallback = new AtomicBoolean();
        queue.subQueue("first").offerMessage(oldReleases::incrementAndGet);
        queue.subQueue("second").offerMessage(oldReleases::incrementAndGet);
        ProtoRcvQueueView<Release> oldFirst = queue.queueView("first");
        ProtoRcvQueueView<Release> oldSecond = queue.queueView("second");
        queue.offerMessage(() -> {
            emptyDuringCallback.set(queue.slotSize() == 1 && queue.queueNames().isEmpty() && !oldFirst.hasMore() && !oldSecond.hasMore());
            queue.subQueue("first").offerMessage(replacementReleases::incrementAndGet);
            oldFirst.discard();
            oldSecond.discard();
        });
        try {
            queue.clearAndRelease();
            assertTrue(emptyDuringCallback.get());
            assertEquals(2, oldReleases.get());
            assertEquals(0, replacementReleases.get());
            assertEquals(3, queue.slotSize());
            assertEquals(1, queue.queueView("first").queueSize());
        } finally {
            queue.clearAndRelease();
        }

        assertEquals(1, replacementReleases.get());
    }

    private void exercise(boolean reentrant, boolean throwing) {
        ProtoQueue<Release> queue = new ProtoQueue<>(3);
        AtomicInteger first = new AtomicInteger();
        AtomicInteger second = new AtomicInteger();
        AtomicInteger third = new AtomicInteger();
        assertTrue(queue.offerMessage(() -> {
            if (first.incrementAndGet() == 1) {
                if (reentrant) {
                    queue.clearAndRelease();
                }
                if (throwing) {
                    throw new AssertionError("injected release failure");
                }
            }
        }));
        assertTrue(queue.offerMessage(second::incrementAndGet));
        assertTrue(queue.offerMessage(third::incrementAndGet));
        ProtoRcvQueueView<Release> view = null;
        if (this.operation.startsWith("view-")) {
            queue.drainToQueue("stream", 1);
            view = queue.queueView("stream");
        }
        Throwable failure = null;
        try {
            switch (this.operation) {
                case "main-skip":
                    queue.skipMessage(1);
                    break;
                case "main-clear":
                    queue.clearAndRelease();
                    break;
                case "view-skip":
                    view.skipMessage(1);
                    break;
                case "view-discard":
                    view.discard();
                    break;
                default:
                    throw new AssertionError(this.operation);
            }
        } catch (Throwable caught) {
            failure = caught;
        } finally {
            queue.clearAndRelease();
        }

        String observed = "releases=" + first + "," + second + "," + third + "; slots=" + queue.slotSize();
        if (failure != null) {
            throw new AssertionError(observed, failure);
        }

        assertEquals(1, first.get(), observed);
        assertEquals(1, second.get(), observed);
        assertEquals(1, third.get(), observed);
        assertEquals(3, queue.slotSize());
        assertEquals(0, queue.queueSize());
        assertTrue(queue.queueNames().isEmpty());
        assertTrue(queue.offerMessage(third::incrementAndGet));
        if (view != null) {
            view.discard();
        }
        assertEquals(1, third.get(), "a stale view must not release a newly admitted item");
        queue.clearAndRelease();

        assertEquals(2, third.get());
        assertEquals(3, queue.slotSize());
    }
}
