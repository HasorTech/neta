/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.assertEquals;

public final class QuicWriteCreditTestSupport {
    private QuicWriteCreditTestSupport() {
    }

    public static int waitingWriters(QuicChannel channel) {
        return channel.asyncChannel().waitingCreditWriterCount();
    }

    public static int activeMessageWriters(QuicChannel channel) {
        return channel.asyncChannel().activeMessageWriterCount();
    }

    public static void awaitWriters(QuicChannel channel, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (waitingWriters(channel) != expected && System.nanoTime() < deadline) {
            Thread.sleep(2);
        }
        assertEquals(expected, waitingWriters(channel));
    }
}
