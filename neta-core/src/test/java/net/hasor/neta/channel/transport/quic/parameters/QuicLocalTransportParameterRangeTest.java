/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.parameters;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import net.hasor.neta.channel.transport.quic.QuicSoConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicLocalTransportParameterRangeTest {
    @Test
    void acceptsOnlyEncodableLocalTransportParameters() {
        QuicSoConfig config = new QuicSoConfig();
        assertAll(() -> checkRange(config::setTpMaxIdleTimeout, config::getTpMaxIdleTimeout), () -> checkRange(config::setTpInitialFrameMaxData, config::getTpInitialFrameMaxData), () -> checkRange(config::setTpInitialMaxStreamDataBidiLocal, config::getTpInitialMaxStreamDataBidiLocal), () -> checkRange(config::setTpInitialMaxStreamDataBidiRemote, config::getTpInitialMaxStreamDataBidiRemote), () -> checkRange(config::setTpInitialMaxStreamDataUni, config::getTpInitialMaxStreamDataUni), () -> checkRange(config::setTpInitialDatagramFrameMaxData, config::getTpInitialDatagramFrameMaxData));
    }

    private void checkRange(LongConsumer set, LongSupplier get) {
        long maximum = (1L << 62) - 1;
        set.accept(0);
        assertEquals(0, get.getAsLong());
        set.accept(maximum);
        assertEquals(maximum, get.getAsLong());
        assertThrows(IllegalArgumentException.class, () -> set.accept(maximum + 1));
        assertThrows(IllegalArgumentException.class, () -> set.accept(-1));
        assertEquals(maximum, get.getAsLong());
    }
}
