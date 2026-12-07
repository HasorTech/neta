/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.example;
import net.hasor.raft.RaftCommandHandler;

final class LastValueCommandHandler implements RaftCommandHandler {
    private byte[] value = new byte[0];

    byte[] value() {
        return value;
    }

    @Override
    public void apply(long index, byte[] command) {
        value = command;
    }

    @Override
    public byte[] snapshot() {
        return value.clone();
    }

    @Override
    public void restore(byte[] snapshot) {
        value = snapshot;
    }
}
