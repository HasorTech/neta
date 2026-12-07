/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.frame;
import java.nio.ByteOrder;
import net.hasor.neta.codec.LengthFieldBasedFrameHandler;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class LengthFieldFrameConfigurationTest extends LengthFieldFrameTestSupport {
    @Test
    public void constructor_nullByteOrder() {
        Assertions.assertThrows(NullPointerException.class, () -> {
            new LengthFieldBasedFrameHandler(0, null, 2);
        });
    }

    @Test
    public void constructor_negativeLengthFieldOffset() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new LengthFieldBasedFrameHandler(-1, ByteOrder.BIG_ENDIAN, 2);
        });
    }

    @Test
    public void constructor_zeroLengthFieldLength() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new LengthFieldBasedFrameHandler(0, ByteOrder.BIG_ENDIAN, 0);
        });
    }

    @Test
    public void constructor_negativeInitialBytesToStrip() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new LengthFieldBasedFrameHandler(0, ByteOrder.BIG_ENDIAN, 2, -1);
        });
    }
}
