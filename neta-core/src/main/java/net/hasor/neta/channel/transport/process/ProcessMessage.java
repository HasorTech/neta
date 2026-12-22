/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
/** Typed process data or a terminal result. */
public interface ProcessMessage {
    ProcessMessageType getType();
}
