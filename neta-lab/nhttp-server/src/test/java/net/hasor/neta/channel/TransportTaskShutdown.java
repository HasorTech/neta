/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import static org.junit.jupiter.api.Assertions.*;

public final class TransportTaskShutdown {
    private TransportTaskShutdown() {
    }

    /** Stop protocol tasks while the TCP provider still owns the I/O executor. */
    public static void stop(SoContext context) {
        SoContextService service = (SoContextService) context;
        service.shutdown(false);
        var rejected = service.submitSoTask(new SimpleTask(() -> fail("task ran after shutdown")), null);
        assertTrue(rejected.isDone());
        assertInstanceOf(IllegalStateException.class, rejected.getCause());
        assertFalse(service.getIoExecutor().isShutdown(), "native I/O must still process the peer's CLOSE");
    }
}
