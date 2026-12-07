/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.sctp;
import net.hasor.neta.channel.*;

/**
 * SCTP channel implementation bound to the application-level protocol pipeline.
 * <p>This class wraps {@link SctpAsyncChannel}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
public class SctpChannel extends NetChannel {
    SctpChannel(NetListen forListen, ProtoInitializer initializer, SctpAsyncChannel asyncChannel, SoContextService context) {
        super(asyncChannel.getChannelId(), new NetMonitor(), forListen, initializer, asyncChannel, context);
    }
}
