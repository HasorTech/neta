/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import java.net.InetSocketAddress;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public final class KwikPathValidationTrace {
    private static final String                      PREFIX    = "Path validated: ";
    private final        LinkedBlockingQueue<String> validated = new LinkedBlockingQueue<>();

    volatile KwikMigrationSocket migrationSocket;

    public void info(String message) {
        var socket = migrationSocket;
        if (socket != null && (message.startsWith("Immediately migrating connection to validated address: ") || message.startsWith("Receiving non-probing packet on new (validated) path; migrating connection to "))) {
            socket.beforeMigration();
        }
        if (message.startsWith(PREFIX)) {
            validated.add(message.substring(PREFIX.length()));
        }
    }

    public void await(InetSocketAddress address) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        String entry;
        do {
            entry = validated.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            assertNotNull(entry, "Kwik reverse path validation " + address);
        } while (!entry.equals(address.toString()) && !entry.startsWith(address + " ("));
    }
}
