/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf.lifecycle;
import java.lang.ref.Reference;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import net.hasor.neta.bytebuf.ResourceLeakDetector;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class ResourceLeakDetectorAttributionTest {
    @Test
    public void anotherDetectorReportsTheOriginalResourceType() {
        assumeTrue(ResourceLeakDetector.getLevel() != ResourceLeakDetector.Level.DISABLED);
        ResourceLeakDetector<Object> source = new ResourceLeakDetector<>("DetectorTestResource");
        ResourceLeakDetector<Object> next = new ResourceLeakDetector<>("UnrelatedResource");
        Object referent = new Object();
        ResourceLeakDetector.ResourceLeak leak = tracked(source, referent);
        List<String> messages = new ArrayList<>();
        Logger logger = Logger.getLogger(ResourceLeakDetector.class.getName());
        Level previous = logger.getLevel();
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                messages.add(record.getMessage());
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        logger.addHandler(capture);
        logger.setLevel(Level.ALL);
        try {
            // Enqueue the reference directly so attribution does not depend on GC timing.
            assertTrue(((Reference<?>) leak).enqueue());
            drain(next, referent);
            drain(next, referent);

            assertEquals(1, messages.stream().filter(message -> message.startsWith("LEAK: DetectorTestResource.release()")).count(), messages.toString());
            assertFalse(messages.stream().anyMatch(message -> message.startsWith("LEAK: UnrelatedResource.release()")), messages.toString());
        } finally {
            leak.close();
            logger.removeHandler(capture);
            logger.setLevel(previous);
            Reference.reachabilityFence(referent);
        }
    }

    private static ResourceLeakDetector.ResourceLeak tracked(ResourceLeakDetector<Object> detector, Object referent) {
        for (int i = 0; i < 128; i++) {
            ResourceLeakDetector.ResourceLeak leak = detector.open(referent);
            if (leak instanceof Reference<?>) {
                return leak;
            }

            leak.close();
        }
        throw new AssertionError("No tracked reference within one sampling interval");
    }

    private static void drain(ResourceLeakDetector<Object> detector, Object referent) {
        for (int i = 0; i < 128; i++)
            detector.open(referent).close();
    }
}
