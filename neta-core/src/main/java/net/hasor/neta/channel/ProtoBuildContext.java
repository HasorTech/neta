/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.function.Consumer;
import net.hasor.neta.channel.routing.*;

/**
 * Configures one connection, route or partition during its {@link ProtoInitializer} callback.
 * Start a typed chain with a {@code next*} method. Each node is installed immediately.
 * The first duplexer supplies both message types. A decoder or encoder alone assumes the
 * same wire type in both directions. For asymmetric endpoints or a different default
 * configuration, use {@link #withConfig(ProtoConfig)} with explicit type arguments.
 * <p>Use {@code addFirst} or {@code addLast} for individual insertions without chaining.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-29
 */
public interface ProtoBuildContext extends ProtoContext {
    /** Start a chain with the given node defaults. Other chains on this context are unaffected. */
    default <IN, OUT> ProtoBuilder<IN, OUT> withConfig(ProtoConfig config) {
        return new ProtoBuilder<>(this, config);
    }

    /** Run another initializer on this context at the current position. */
    default <IN, OUT> ProtoBuilder<IN, OUT> nextInitializer(ProtoInitializer initializer) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextInitializer(initializer);
    }

    /** Declare the types exposed to the next node by the initializer. */
    default <IN, OUT> ProtoBuilder<IN, OUT> nextInitializer(Class<IN> rcvDown, Class<OUT> sndUp, ProtoInitializer initializer) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextInitializer(rcvDown, sndUp, initializer);
    }

    /** Append a duplexer and infer the types seen by the next node. */
    default <IN, RCV, SND, OUT> ProtoBuilder<RCV, SND> nextDuplex(ProtoDuplex<IN, RCV, SND, OUT> duplexer) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextDuplex(duplexer);
    }

    default <IN, RCV, SND, OUT> ProtoBuilder<RCV, SND> nextDuplex(String name, ProtoDuplex<IN, RCV, SND, OUT> duplexer) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextDuplex(name, duplexer);
    }

    default <IN, RCV, SND, OUT> ProtoBuilder<RCV, SND> nextDuplex(String name, ProtoConfig protoConf, ProtoDuplex<IN, RCV, SND, OUT> duplexer) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextDuplex(name, protoConf, duplexer);
    }

    default <IN, RCV, SND, OUT> ProtoBuilder<RCV, SND> nextDuplex(ProtoHandler<IN, RCV> decoder, ProtoHandler<SND, OUT> encoder) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextDuplex(decoder, encoder);
    }

    default <IN, RCV, SND, OUT> ProtoBuilder<RCV, SND> nextDuplex(String name, ProtoHandler<IN, RCV> decoder, ProtoHandler<SND, OUT> encoder) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextDuplex(name, decoder, encoder);
    }

    default <IN, RCV, SND, OUT> ProtoBuilder<RCV, SND> nextDuplex(String name, ProtoConfig protoConf, ProtoHandler<IN, RCV> decoder, ProtoHandler<SND, OUT> encoder) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextDuplex(name, protoConf, decoder, encoder);
    }

    /** Decode incoming messages and keep the incoming wire type for outbound data. */
    default <IN, OUT> ProtoBuilder<OUT, IN> nextDecoder(ProtoHandler<IN, OUT> decoder) {
        return this.<IN, IN>withConfig(ProtoConfig.DEFAULT).nextDecoder(decoder);
    }

    default <IN, OUT> ProtoBuilder<OUT, IN> nextDecoder(String name, ProtoHandler<IN, OUT> decoder) {
        return this.<IN, IN>withConfig(ProtoConfig.DEFAULT).nextDecoder(name, decoder);
    }

    default <IN, OUT> ProtoBuilder<OUT, IN> nextDecoder(String name, ProtoConfig protoConf, ProtoHandler<IN, OUT> decoder) {
        return this.<IN, IN>withConfig(ProtoConfig.DEFAULT).nextDecoder(name, protoConf, decoder);
    }

    /** Encode outgoing messages and keep the outgoing wire type for inbound data. */
    default <IN, OUT> ProtoBuilder<OUT, IN> nextEncoder(ProtoHandler<IN, OUT> encoder) {
        return this.<OUT, OUT>withConfig(ProtoConfig.DEFAULT).nextEncoder(encoder);
    }

    default <IN, OUT> ProtoBuilder<OUT, IN> nextEncoder(String name, ProtoHandler<IN, OUT> encoder) {
        return this.<OUT, OUT>withConfig(ProtoConfig.DEFAULT).nextEncoder(name, encoder);
    }

    default <IN, OUT> ProtoBuilder<OUT, IN> nextEncoder(String name, ProtoConfig protoConf, ProtoHandler<IN, OUT> encoder) {
        return this.<OUT, OUT>withConfig(ProtoConfig.DEFAULT).nextEncoder(name, protoConf, encoder);
    }

    /** Select a branch once, starting with a branch name or a data selector. */
    default <IN, OUT> ProtoBuilder<IN, OUT> nextRouteAsStatic(String name, String initialRoute, Consumer<ProtoRoutingBuilder<IN, OUT>> branches) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextRouteAsStatic(name, initialRoute, branches);
    }

    default <IN, OUT> ProtoBuilder<IN, OUT> nextRouteAsStatic(String name, ProtoConfig protoConf, String initialRoute,//
            Consumer<ProtoRoutingBuilder<IN, OUT>> branches) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextRouteAsStatic(name, protoConf, initialRoute, branches);
    }

    default <IN, OUT> ProtoBuilder<IN, OUT> nextRouteAsStatic(String name, ProtoRoutingDataSelector<IN, OUT> routing,//
            Consumer<ProtoRoutingBuilder<IN, OUT>> branches) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextRouteAsStatic(name, routing, branches);
    }

    default <IN, OUT> ProtoBuilder<IN, OUT> nextRouteAsStatic(String name, ProtoConfig protoConf, ProtoRoutingDataSelector<IN, OUT> routing,//
            Consumer<ProtoRoutingBuilder<IN, OUT>> branches) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextRouteAsStatic(name, protoConf, routing, branches);
    }

    /** Select a branch when an event arrives. */
    default <IN, OUT> ProtoBuilder<IN, OUT> nextRouteByEvent(String name, ProtoRoutingEventSelector routing,//
            Consumer<ProtoRoutingBuilder<IN, OUT>> branches) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextRouteByEvent(name, routing, branches);
    }

    default <IN, OUT> ProtoBuilder<IN, OUT> nextRouteByEvent(String name, ProtoConfig protoConf, ProtoRoutingEventSelector routing,//
            Consumer<ProtoRoutingBuilder<IN, OUT>> branches) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextRouteByEvent(name, protoConf, routing, branches);
    }

    /** Select a branch each time input is available. */
    default <IN, OUT> ProtoBuilder<IN, OUT> nextRouteAsRealtime(String name, ProtoRoutingDataSelector<IN, OUT> routing,//
            Consumer<ProtoRoutingBuilder<IN, OUT>> branches) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextRouteAsRealtime(name, routing, branches);
    }

    default <IN, OUT> ProtoBuilder<IN, OUT> nextRouteAsRealtime(String name, ProtoConfig protoConf, ProtoRoutingDataSelector<IN, OUT> routing,//
            Consumer<ProtoRoutingBuilder<IN, OUT>> branches) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextRouteAsRealtime(name, protoConf, routing, branches);
    }

    /** Create an independent pipeline for each partition key. */
    default <IN, OUT> ProtoBuilder<IN, OUT> nextPartition(String name, ProtoPartitionSelector routing,//
            Consumer<ProtoPartitionBuilder<IN, OUT>> initializer) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextPartition(name, routing, initializer);
    }

    default <IN, OUT> ProtoBuilder<IN, OUT> nextPartition(String name, ProtoConfig protoConf, ProtoPartitionSelector routing,//
            Consumer<ProtoPartitionBuilder<IN, OUT>> initializer) {
        return this.<IN, OUT>withConfig(ProtoConfig.DEFAULT).nextPartition(name, protoConf, routing, initializer);
    }

    /**
     * Add a duplex pair to the pipeline head in encoder/decoder form.
     * @param decoder one-way decoder for inbound data
     * @param encoder one-way encoder for outbound data
     */
    void addFirst(ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder);

    /**
     * Add a duplex pair to the pipeline head in encoder/decoder form with a name.
     * @param name duplexer name
     * @param decoder one-way decoder for inbound data
     * @param encoder one-way encoder for outbound data
     */
    void addFirst(String name, ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder);

    /**
     * Add a duplex pair to the pipeline head in encoder/decoder form with a name and config.
     * @param name duplexer name
     * @param protoConf protocol configuration used at this duplexer position
     * @param decoder one-way decoder for inbound data
     * @param encoder one-way encoder for outbound data
     */
    default void addFirst(String name, ProtoConfig protoConf, ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        if (protoConf == null) {
            throw new NullPointerException("protoConf is null.");
        }
        this.addFirst(name, decoder, encoder);
    }

    /**
     * Add a duplexer to the pipeline head.
     * @param duplexer duplexer that should take effect first
     */
    void addFirst(ProtoDuplex<?, ?, ?, ?> duplexer);

    /**
     * Add a duplexer to the pipeline head with a name.
     * @param name duplexer name
     * @param duplexer duplexer that should take effect first
     */
    void addFirst(String name, ProtoDuplex<?, ?, ?, ?> duplexer);

    /**
     * Add a duplexer to the pipeline head with a name and config.
     * @param name duplexer name
     * @param protoConf protocol configuration used at this duplexer position
     * @param duplexer duplexer that should take effect first
     */
    default void addFirst(String name, ProtoConfig protoConf, ProtoDuplex<?, ?, ?, ?> duplexer) {
        if (protoConf == null) {
            throw new NullPointerException("protoConf is null.");
        }
        this.addFirst(name, duplexer);
    }

    /**
     * Add a duplex pair to the pipeline tail in encoder/decoder form.
     * @param decoder one-way decoder for inbound data
     * @param encoder one-way encoder for outbound data
     */
    void addLast(ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder);

    /**
     * Add a duplex pair to the pipeline tail in encoder/decoder form with a name.
     * @param name duplexer name
     * @param decoder one-way decoder for inbound data
     * @param encoder one-way encoder for outbound data
     */
    void addLast(String name, ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder);

    /**
     * Add a duplex pair to the pipeline tail in encoder/decoder form with a name and config.
     * @param name duplexer name
     * @param protoConf protocol configuration used at this duplexer position
     * @param decoder one-way decoder for inbound data
     * @param encoder one-way encoder for outbound data
     */
    default void addLast(String name, ProtoConfig protoConf, ProtoHandler<?, ?> decoder, ProtoHandler<?, ?> encoder) {
        if (protoConf == null) {
            throw new NullPointerException("protoConf is null.");
        }
        this.addLast(name, decoder, encoder);
    }

    /**
     * Add a duplexer to the pipeline tail.
     * @param duplexer duplexer to be used as postprocessing
     */
    void addLast(ProtoDuplex<?, ?, ?, ?> duplexer);

    /**
     * Add a duplexer to the pipeline tail with a name.
     * @param name duplexer name
     * @param duplexer duplexer to be used as postprocessing
     */
    void addLast(String name, ProtoDuplex<?, ?, ?, ?> duplexer);

    /**
     * Add a duplexer to the pipeline tail with a name and config.
     * @param name duplexer name
     * @param protoConf protocol configuration used at this duplexer position
     * @param duplexer duplexer to be used as postprocessing
     */
    default void addLast(String name, ProtoConfig protoConf, ProtoDuplex<?, ?, ?, ?> duplexer) {
        if (protoConf == null) {
            throw new NullPointerException("protoConf is null.");
        }
        this.addLast(name, duplexer);
    }

    /**
     * Add an encoder to the pipeline head.
     * @param encoder one-way encoder for outbound data
     */
    void addFirstEncoder(ProtoHandler<?, ?> encoder);

    /**
     * Add an encoder to the pipeline head with a name.
     * @param name handler name
     * @param encoder one-way encoder for outbound data
     */
    void addFirstEncoder(String name, ProtoHandler<?, ?> encoder);

    /**
     * Add an encoder to the pipeline head with a name and config.
     * @param name handler name
     * @param protoConf protocol configuration used at this handler position
     * @param encoder one-way encoder for outbound data
     */
    default void addFirstEncoder(String name, ProtoConfig protoConf, ProtoHandler<?, ?> encoder) {
        if (protoConf == null) {
            throw new NullPointerException("protoConf is null.");
        }
        this.addFirstEncoder(name, encoder);
    }

    /**
     * Add an encoder to the pipeline tail.
     * @param encoder one-way encoder for outbound data
     */
    void addLastEncoder(ProtoHandler<?, ?> encoder);

    /**
     * Add an encoder to the pipeline tail with a name.
     * @param name handler name
     * @param encoder one-way encoder for outbound data
     */
    void addLastEncoder(String name, ProtoHandler<?, ?> encoder);

    /**
     * Add an encoder to the pipeline tail with a name and config.
     * @param name handler name
     * @param protoConf protocol configuration used at this handler position
     * @param encoder one-way encoder for outbound data
     */
    default void addLastEncoder(String name, ProtoConfig protoConf, ProtoHandler<?, ?> encoder) {
        if (protoConf == null) {
            throw new NullPointerException("protoConf is null.");
        }
        this.addLastEncoder(name, encoder);
    }

    /**
     * Add a decoder to the pipeline head.
     * @param decoder one-way decoder for inbound data
     */
    void addFirstDecoder(ProtoHandler<?, ?> decoder);

    /**
     * Add a decoder to the pipeline head with a name.
     * @param name handler name
     * @param decoder one-way decoder for inbound data
     */
    void addFirstDecoder(String name, ProtoHandler<?, ?> decoder);

    /**
     * Add a decoder to the pipeline head with a name and config.
     * @param name handler name
     * @param protoConf protocol configuration used at this handler position
     * @param decoder one-way decoder for inbound data
     */
    default void addFirstDecoder(String name, ProtoConfig protoConf, ProtoHandler<?, ?> decoder) {
        if (protoConf == null) {
            throw new NullPointerException("protoConf is null.");
        }
        this.addFirstDecoder(name, decoder);
    }

    /**
     * Add a decoder to the pipeline tail.
     * @param decoder one-way decoder for inbound data
     */
    void addLastDecoder(ProtoHandler<?, ?> decoder);

    /**
     * Add a decoder to the pipeline tail with a name.
     * @param name handler name
     * @param decoder one-way decoder for inbound data
     */
    void addLastDecoder(String name, ProtoHandler<?, ?> decoder);

    /**
     * Add a decoder to the pipeline tail with a name and config.
     * @param name handler name
     * @param protoConf protocol configuration used at this handler position
     * @param decoder one-way decoder for inbound data
     */
    default void addLastDecoder(String name, ProtoConfig protoConf, ProtoHandler<?, ?> decoder) {
        if (protoConf == null) {
            throw new NullPointerException("protoConf is null.");
        }
        this.addLastDecoder(name, decoder);
    }
}
