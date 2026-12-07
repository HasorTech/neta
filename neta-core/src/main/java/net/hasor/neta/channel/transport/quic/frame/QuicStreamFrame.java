/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.frame;

/** STREAM fields and the payload's location within its packet. */
public record QuicStreamFrame(long streamId, long offset, int dataStart, int dataLength, boolean fin) {
}
