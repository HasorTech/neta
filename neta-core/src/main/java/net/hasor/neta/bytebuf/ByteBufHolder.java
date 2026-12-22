/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import net.hasor.cobble.function.Release;

/** A message that owns a byte payload and releases it with the message. */
public interface ByteBufHolder extends Release {
    /**
     * Borrow the current payload without retaining or transferring it.
     * @return the payload, or {@code null} when the message owns no buffer
     */
    ByteBuf content();
}
