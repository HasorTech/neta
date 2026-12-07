/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.path;
import tech.kwik.core.cid.ConnectionIdInfo;
import tech.kwik.core.cid.ConnectionIdManager;
import tech.kwik.core.cid.SourceConnectionIdRegistry;
import tech.kwik.core.log.NullLogger;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Reserves the CID carried in preferred_address before Kwik emits further NEW_CONNECTION_ID frames. */
public final class KwikPreferredCid {
    private KwikPreferredCid() {
    }

    public static ConnectionIdInfo reserve(ConnectionIdManager manager) {
        var ids = new SourceConnectionIdRegistry(manager.getConnectionIdLength(), new NullLogger());
        var preferred = ids.generateNew();
        assertEquals(1, preferred.getSequenceNumber());
        // This published Kwik API returns the mutable source CID table.
        assertNull(manager.getAllConnectionIds().putIfAbsent(preferred.getSequenceNumber(), preferred));
        return preferred;
    }
}
