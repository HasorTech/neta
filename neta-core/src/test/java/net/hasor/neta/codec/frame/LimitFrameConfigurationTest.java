/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.frame;
import net.hasor.neta.codec.LimitFrameHandler;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class LimitFrameConfigurationTest extends LimitFrameTestSupport {
    @Test
    public void constructor_minGreaterThanMax() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new LimitFrameHandler(10, 5);
        });
    }

    @Test
    public void constructor_minLessThanOne() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new LimitFrameHandler(0, 10);
        });
    }

    @Test
    public void constructor_negativeMin() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new LimitFrameHandler(-1, 10);
        });
    }
}
