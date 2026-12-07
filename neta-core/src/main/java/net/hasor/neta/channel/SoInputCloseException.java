/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
/**
 * Indicates unusable input, such as an incomplete receive stream or data following a completed
 * stream. Normal remote EOF and explicit input shutdown are delivered through
 * {@link SoInputCloseEvent}, not as an exception. A decoder may reject its remaining
 * partial input with this exception or a more specific protocol exception.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see SoCloseException
 */
public class SoInputCloseException extends SoCloseException {
    public SoInputCloseException(String s) {
        super(s);
    }

    public SoInputCloseException(String s, Throwable e) {
        super(s, e);
    }
}
