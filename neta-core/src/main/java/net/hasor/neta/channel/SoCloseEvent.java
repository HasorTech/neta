/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
/**
 * The base event requests protocol farewell data before shutdownOutput() or graceful close().
 * It travels in the <em>SND</em> direction, from tail to head. Subclasses report closure of one
 * direction; handlers sending farewell data must distinguish this request from those notifications.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-05
 */
public class SoCloseEvent implements SoEventData {
    /** Singleton instance. */
    public static final SoCloseEvent INSTANCE = new SoCloseEvent();

    protected SoCloseEvent() {
    }
}
