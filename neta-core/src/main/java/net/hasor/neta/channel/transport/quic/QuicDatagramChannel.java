/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetMonitor;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoSubChannel;
import net.hasor.neta.codec.ssl.SslContext;

/**
 * QUIC DATAGRAM subchannel for unreliable messages defined by RFC 9221.
 * <p>Each QUIC connection holds at most one DATAGRAM channel instance. It has an independent pipeline,
 * can be created explicitly through {@link QuicChannel#openDatagramChannel()}, and can also be created lazily on demand
 * when the peer sends DATAGRAM data for the first time.
 * <pre>
 *   QuicChannel
 *      |
 *      +--> QuicDatagramChannel (0 or 1 instance per connection)
 *          |
 *          +--> Unreliable message processing pipeline
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @see QuicChannel#openDatagramChannel()
 */
public class QuicDatagramChannel extends NetChannel implements SoSubChannel {
    private final QuicChannel parent;

    QuicDatagramChannel(QuicChannel parent, QuicDatagramChannelAsync asyncChannel, ProtoInitializer initializer) throws IOException {
        this(parent, asyncChannel, initializer, new QuicPipelineInitialization());
    }

    private QuicDatagramChannel(QuicChannel parent, QuicDatagramChannelAsync asyncChannel, ProtoInitializer initializer, QuicPipelineInitialization pipeline) throws IOException {
        super(asyncChannel.getChannelId(), new NetMonitor(), parent.getListen(), pipeline, asyncChannel, parent.asyncChannel().getContext());
        this.parent = parent;
        pipeline.configure(initializer, parent.getSslContext());
    }

    /**
     * Returns the parent connection channel that owns this DATAGRAM subchannel.
     */
    @Override
    public QuicChannel getParent() {
        return this.parent;
    }

    /**
     * Returns the SSL context from the parent QUIC connection.
     * @return returns null when SSL is not enabled
     */
    public SslContext getSslContext() {
        return this.parent.getSslContext();
    }

    Future<NetChannel> sendEarlyPayload(byte[] payload) {
        return sendEncoded(new Object[] { payload.clone() });
    }

    /** Sets the default priority for ordinary DATAGRAM writes (0 highest, 7 lowest). */
    public QuicDatagramChannel setPriority(int priority) {
        ((QuicDatagramChannelAsync) this.getAsyncChannel()).setPriority(priority);
        return this;
    }
}
