/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.process;
/** Direction is from the parent process. EXIT follows the last bytes of both output pipes. */
public enum ProcessMessageType {
    STDIN,
    STDOUT,
    STDERR,
    EXIT
}
