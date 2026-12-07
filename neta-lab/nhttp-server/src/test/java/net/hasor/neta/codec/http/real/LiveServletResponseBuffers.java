/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.lang.management.ManagementFactory;
import java.util.concurrent.TimeUnit;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import net.hasor.cobble.StringUtils;
import net.hasor.nhttp.server.internal.InternalServletResponse;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** Reads live counts from the VM without obtaining any response buffer reference. */
public final class LiveServletResponseBuffers {
    private static final String NAME = InternalServletResponse.class.getName() + "$ResponseBuffer";

    private final MBeanServer beans      = ManagementFactory.getPlatformMBeanServer();
    private final ObjectName  diagnostic = ObjectName.getInstance("com.sun.management:type=DiagnosticCommand");
    private final boolean     supported  = this.beans.isRegistered(this.diagnostic);
    private final long        initialCount;

    public LiveServletResponseBuffers() throws Exception {
        if (this.supported) {
            this.initialCount = count();
        } else {
            this.initialCount = 0;
            System.out.println("Live response buffer counting is unavailable on this JVM");
        }
    }

    private long count() throws Exception {
        String histogram = (String) this.beans.invoke(this.diagnostic, "gcClassHistogram", new Object[] { new String[0] }, new String[] { String[].class.getName() });
        for (String line : histogram.split("\\R")) {
            String[] columns = line.strip().split("\\s+", 5);
            if (columns.length >= 4 && StringUtils.equals(NAME, columns[3])) {
                return Long.parseLong(columns[1]);
            }
        }
        return 0;
    }

    public void assertCount(int expectedCount) throws Exception {
        if (this.supported) {
            assertEquals(this.initialCount + expectedCount, count(), "live servlet response buffers changed by an unexpected amount");
        }
    }

    public void awaitCount(int expectedCount) throws Exception {
        if (!this.supported) {
            return;
        }

        long expected = this.initialCount + expectedCount;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        long actual = count();
        while (actual != expected && System.nanoTime() < deadline) {
            Thread.sleep(25);
            actual = count();
        }
        assertEquals(expected, actual, "live servlet response buffers did not reach the expected count");
    }
}
