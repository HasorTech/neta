/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import org.junit.jupiter.api.Test;

public class TcpReadTimeoutTest extends TcpReadTestSupport {
    @Test
    public void rcvReadTimeoutTest_01() throws Throwable {
        assertReadTimeout(false);
    }

    @Test
    public void rcvReadTimeoutTest_02() throws Throwable {
        assertReadTimeout(true);
    }
}
