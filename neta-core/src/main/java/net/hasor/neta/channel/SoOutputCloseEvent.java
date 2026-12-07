/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
/**
 * The channel output has shut down. Further writes are rejected; input may remain open.
 */
public final class SoOutputCloseEvent extends SoCloseEvent {
    public static final SoOutputCloseEvent INSTANCE = new SoOutputCloseEvent();

    private SoOutputCloseEvent() {
    }
}
