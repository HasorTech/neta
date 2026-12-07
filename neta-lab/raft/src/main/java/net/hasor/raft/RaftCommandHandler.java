/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.util.Objects;
import net.hasor.cobble.function.ESupplier;
import net.hasor.raft.model.RaftConstants;

/** Applies committed application commands and manages their state snapshots. Start each node with an empty handler. */
public interface RaftCommandHandler {
    /** Apply a committed command deterministically. Internal leadership entries are omitted. */
    void apply(long index, byte[] command) throws Exception;

    /** Capture the complete state through the last applied index. */
    byte[] snapshot() throws Exception;

    /**
     * Captures a consistent view on the Raft thread and returns its encoder.
     * The encoder runs on a worker while new commands may be applied.
     * Implementations that override this method must give the encoder a detached view.
     */
    default ESupplier<byte[], Exception> prepareSnapshot() throws Exception {
        byte[] data = Objects.requireNonNull(snapshot(), "snapshot");
        byte[] captured = data.length <= RaftConstants.MAX_SNAPSHOT ? data.clone() : null;
        return () -> captured;
    }

    /** Replace the entire state with the supplied snapshot. */
    void restore(byte[] snapshot) throws Exception;
}
