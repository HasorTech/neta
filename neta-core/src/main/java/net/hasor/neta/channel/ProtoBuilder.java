/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.Objects;
import java.util.function.Consumer;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.routing.*;

/**
 * Typed view of the tail of a pipeline being configured by a {@link ProtoInitializer}.
 * Each call appends directly to the same {@link ProtoBuildContext}. The returned view
 * describes the inbound and outbound types for the next node in the chain.
 * @param <RCV_UP> messages received from the preceding node
 * @param <SND_DOWN> messages sent to the preceding node
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-20
 */
public final class ProtoBuilder<RCV_UP, SND_DOWN> {
    private final ProtoBuildContext context;
    private final ProtoConfig       defaultConf;

    ProtoBuilder(ProtoBuildContext context, ProtoConfig defaultConf) {
        this.context = context;
        this.defaultConf = Objects.requireNonNull(defaultConf, "protoConf is null.");
    }

    // The builder only stores the context and configuration. Message types describe the
    // current tail at compile time, so advancing the chain needs no new builder or handler.
    @SuppressWarnings("unchecked")
    private <IN, OUT> ProtoBuilder<IN, OUT> tail() {
        return (ProtoBuilder<IN, OUT>) this;
    }

    /**
     * Run the initializer at this position each time the pipeline is configured. It receives
     * the same build context as the surrounding steps and controls its own node settings.
     * Use this overload at the end of a chain or when the exposed message types stay the same.
     * @param initializer pipeline fragment to install
     * @return the builder with its current receive and send types
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextInitializer(ProtoInitializer initializer) {
        Objects.requireNonNull(initializer, "initializer is null.").config(this.context);
        return this;
    }

    /**
     * Append an initializer that changes the message types seen by subsequent steps.
     * The caller declares these types because {@link ProtoInitializer} carries no type information.
     * @param rcvDown inbound type delivered to the next handler
     * @param sndUp outbound type accepted from the next handler
     * @param initializer pipeline fragment to install
     * @return the builder with the declared receive and send types
     */
    public <RCV_DOWN, SND_UP> ProtoBuilder<RCV_DOWN, SND_UP> nextInitializer(Class<RCV_DOWN> rcvDown, Class<SND_UP> sndUp, ProtoInitializer initializer) {
        Objects.requireNonNull(rcvDown, "rcvDown is null.");
        Objects.requireNonNull(sndUp, "sndUp is null.");
        this.nextInitializer(initializer);
        return this.tail();
    }

    /**
     * Append a duplexer at the current build position, using the handler class name as the node
     * name.
     * <p>The duplexer participates in both the receive chain and the send chain. After it is
     * appended, the new receive output type becomes {@code RCV_DOWN}, and the new send input type
     * becomes {@code SND_UP}.</p>
     * @param duplexer duplexer to append
     * @param <RCV_DOWN> receive output type after this duplexer processes inbound data
     * @param <SND_UP> send input type before this duplexer processes outbound data
     * @return the next builder view after appending this duplexer
     */
    public <RCV_DOWN, SND_UP> ProtoBuilder<RCV_DOWN, SND_UP> nextDuplex(ProtoDuplex<RCV_UP, RCV_DOWN, SND_UP, SND_DOWN> duplexer) {
        return this.nextDuplex(duplexer.getClass().getSimpleName(), this.defaultConf, duplexer);
    }

    /**
     * Append a duplexer at the current build position with an explicit node name.
     * @param name node name
     * @param duplexer duplexer to append
     * @param <RCV_DOWN> receive output type after this duplexer processes inbound data
     * @param <SND_UP> send input type before this duplexer processes outbound data
     * @return the next builder view after appending this duplexer
     */
    public <RCV_DOWN, SND_UP> ProtoBuilder<RCV_DOWN, SND_UP> nextDuplex(String name, ProtoDuplex<RCV_UP, RCV_DOWN, SND_UP, SND_DOWN> duplexer) {
        return this.nextDuplex(name, this.defaultConf, duplexer);
    }

    /**
     * Append a duplexer at the current build position with an explicit node name and config.
     * @param name node name
     * @param protoConf node configuration such as queue capacities
     * @param duplexer duplexer to append
     * @param <RCV_DOWN> receive output type after this duplexer processes inbound data
     * @param <SND_UP> send input type before this duplexer processes outbound data
     * @return the next builder view after appending this duplexer
     */
    public <RCV_DOWN, SND_UP> ProtoBuilder<RCV_DOWN, SND_UP> nextDuplex(String name, ProtoConfig protoConf, ProtoDuplex<RCV_UP, RCV_DOWN, SND_UP, SND_DOWN> duplexer) {
        this.context.addLast(name, protoConf, duplexer);
        return this.tail();
    }

    /**
     * Append a duplex step composed from a decoder and an encoder.
     * <p>The receive direction is handled by {@code decoder}, and the send direction is handled by
     * {@code encoder}. This overload automatically derives a default node name in the form
     * {@code decoderName/encoderName}.</p>
     * @param decoder decoder that converts {@code RCV_UP} to {@code RCV_DOWN}
     * @param encoder encoder that converts {@code SND_UP} to {@code SND_DOWN}
     * @param <RCV_DOWN> new receive output type after appending this step
     * @param <SND_UP> new send input type after appending this step
     * @return the next builder view after appending this step
     */
    public <RCV_DOWN, SND_UP> ProtoBuilder<RCV_DOWN, SND_UP> nextDuplex(ProtoHandler<RCV_UP, RCV_DOWN> decoder, ProtoHandler<SND_UP, SND_DOWN> encoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        Objects.requireNonNull(encoder, "encoder is null.");

        String decName = decoder.getClass().getSimpleName();
        String encName = encoder.getClass().getSimpleName();
        decName = StringUtils.isBlank(decName) ? Integer.toHexString(System.identityHashCode(decoder)) : decName;
        encName = StringUtils.isBlank(encName) ? Integer.toHexString(System.identityHashCode(encoder)) : encName;

        String name = String.format("%s/%s", decName, encName);
        return this.nextDuplex(name, this.defaultConf, decoder, encoder);
    }

    /**
     * Append a duplex step composed from a decoder and an encoder with an explicit name.
     * @param name node name
     * @param decoder decoder that converts {@code RCV_UP} to {@code RCV_DOWN}
     * @param encoder encoder that converts {@code SND_UP} to {@code SND_DOWN}
     * @param <RCV_DOWN> new receive output type after appending this step
     * @param <SND_UP> new send input type after appending this step
     * @return the next builder view after appending this step
     */
    public <RCV_DOWN, SND_UP> ProtoBuilder<RCV_DOWN, SND_UP> nextDuplex(String name, ProtoHandler<RCV_UP, RCV_DOWN> decoder, ProtoHandler<SND_UP, SND_DOWN> encoder) {
        return this.nextDuplex(name, this.defaultConf, decoder, encoder);
    }

    /**
     * Append a duplex step composed from a decoder and an encoder with an explicit name and config.
     * @param name node name
     * @param protoConf node configuration such as queue capacities
     * @param decoder decoder that converts {@code RCV_UP} to {@code RCV_DOWN}
     * @param encoder encoder that converts {@code SND_UP} to {@code SND_DOWN}
     * @param <RCV_DOWN> new receive output type after appending this step
     * @param <SND_UP> new send input type after appending this step
     * @return the next builder view after appending this step
     */
    public <RCV_DOWN, SND_UP> ProtoBuilder<RCV_DOWN, SND_UP> nextDuplex(String name, ProtoConfig protoConf, ProtoHandler<RCV_UP, RCV_DOWN> decoder, ProtoHandler<SND_UP, SND_DOWN> encoder) {
        this.context.addLast(name, protoConf, decoder, encoder);
        return this.tail();
    }

    /**
     * Append a decoder only on the receive direction while keeping the send-direction type
     * unchanged.
     * <p>This is suitable for inbound-only transformations, for example decoding a byte stream into
     * message objects.</p>
     * @param decoder decoder that converts {@code RCV_UP} to {@code RCV_DOWN}
     * @param <RCV_DOWN> new receive output type after appending this handler
     * @return the next builder view after appending this one-way handler
     */
    public <RCV_DOWN> ProtoBuilder<RCV_DOWN, SND_DOWN> nextDecoder(ProtoHandler<RCV_UP, RCV_DOWN> decoder) {
        Objects.requireNonNull(decoder, "decoder is null.");
        String decName = decoder.getClass().getSimpleName();
        decName = StringUtils.isBlank(decName) ? "Unknown" : decName;

        String name = String.format("%s/--", decName);
        return this.nextDecoder(name, this.defaultConf, decoder);
    }

    /**
     * Append a decoder only on the receive direction with an explicit name, while keeping the
     * send-direction type unchanged.
     * @param name node name
     * @param decoder decoder that converts {@code RCV_UP} to {@code RCV_DOWN}
     * @param <RCV_DOWN> new receive output type after appending this handler
     * @return the next builder view after appending this one-way handler
     */
    public <RCV_DOWN> ProtoBuilder<RCV_DOWN, SND_DOWN> nextDecoder(String name, ProtoHandler<RCV_UP, RCV_DOWN> decoder) {
        return this.nextDecoder(name, this.defaultConf, decoder);
    }

    /**
     * Append a decoder only on the receive direction with an explicit name and config, while
     * keeping the send-direction type unchanged.
     * @param name node name
     * @param protoConf node configuration such as queue capacities
     * @param decoder decoder that converts {@code RCV_UP} to {@code RCV_DOWN}
     * @param <RCV_DOWN> new receive output type after appending this handler
     * @return the next builder view after appending this one-way handler
     */
    public <RCV_DOWN> ProtoBuilder<RCV_DOWN, SND_DOWN> nextDecoder(String name, ProtoConfig protoConf, ProtoHandler<RCV_UP, RCV_DOWN> decoder) {
        this.context.addLastDecoder(name, protoConf, decoder);
        return this.tail();
    }

    /**
     * Append an encoder only on the send direction while keeping the receive-direction type
     * unchanged.
     * <p>This is suitable for outbound-only transformations, for example encoding a message object
     * into a byte stream.</p>
     * @param encoder encoder that converts {@code SND_UP} to {@code SND_DOWN}
     * @param <SND_UP> new send input type after appending this handler
     * @return the next builder view after appending this one-way handler
     */
    public <SND_UP> ProtoBuilder<RCV_UP, SND_UP> nextEncoder(ProtoHandler<SND_UP, SND_DOWN> encoder) {
        Objects.requireNonNull(encoder, "encoder is null.");
        String decName = encoder.getClass().getSimpleName();
        decName = StringUtils.isBlank(decName) ? "Unknown" : decName;

        String name = String.format("--/%s", decName);
        return this.nextEncoder(name, this.defaultConf, encoder);
    }

    /**
     * Append an encoder only on the send direction with an explicit name, while keeping the
     * receive-direction type unchanged.
     * @param name node name
     * @param encoder encoder that converts {@code SND_UP} to {@code SND_DOWN}
     * @param <SND_UP> new send input type after appending this handler
     * @return the next builder view after appending this one-way handler
     */
    public <SND_UP> ProtoBuilder<RCV_UP, SND_UP> nextEncoder(String name, ProtoHandler<SND_UP, SND_DOWN> encoder) {
        return this.nextEncoder(name, this.defaultConf, encoder);
    }

    /**
     * Append an encoder only on the send direction with an explicit name and config, while keeping
     * the receive-direction type unchanged.
     * @param name node name
     * @param protoConf node configuration such as queue capacities
     * @param encoder encoder that converts {@code SND_UP} to {@code SND_DOWN}
     * @param <SND_UP> new send input type after appending this handler
     * @return the next builder view after appending this one-way handler
     */
    public <SND_UP> ProtoBuilder<RCV_UP, SND_UP> nextEncoder(String name, ProtoConfig protoConf, ProtoHandler<SND_UP, SND_DOWN> encoder) {
        this.context.addLastEncoder(name, protoConf, encoder);
        return this.tail();
    }

    /** Select the initial branch at activation. The control handle can switch it later. */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextRouteAsStatic(String name, String initialRoute, Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        return this.nextRouteAsStatic(name, this.defaultConf, initialRouteSelector(initialRoute), branches);
    }

    /** Select the initial branch at activation with an explicit node configuration. */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextRouteAsStatic(String name, ProtoConfig protoConf, String initialRoute, Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        return this.nextRouteAsStatic(name, protoConf, initialRouteSelector(initialRoute), branches);
    }

    private ProtoRoutingDataSelector<RCV_UP, SND_DOWN> initialRouteSelector(String initialRoute) {
        if (StringUtils.isBlank(initialRoute)) {
            throw new IllegalArgumentException("initialRoute is blank.");
        }
        return (context, incoming, outgoing) -> initialRoute;
    }

    /**
     * Append a routing duplexer using static data routing with an explicit name.
     * <p>At activation and until a branch is selected, {@code routing} is invoked to decide
     * which branch to enter based on the current context and current data. The selected branch must
     * come from the branch pipelines declared in {@code branches}.</p>
     * <p>Static routing caches the selected branch after the first successful route, and later
     * inbound data reuses that result. To switch explicitly, a branch handler can call
     * {@link ProtoRoutingControl#switchRoute(String)} to move to another branch.</p>
     * @param name routing node name
     * @param routing router that chooses a branch based on context or inbound data
     * @param branches callback used to declare branch pipelines
     * @return the next builder view after appending this routing node
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextRouteAsStatic(String name, ProtoRoutingDataSelector<RCV_UP, SND_DOWN> routing, Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        return this.nextRouteAsStatic(name, this.defaultConf, routing, branches);
    }

    /**
     * Append a routing duplexer using static data routing with an explicit name and config.
     * <p>At activation and until a branch is selected, {@code routing} is invoked to decide
     * which branch to enter based on the current context and current data. The selected branch must
     * come from the branch pipelines declared in {@code branches}.</p>
     * <p>Static routing caches the selected branch after the first successful route, and later
     * inbound data reuses that result. To switch explicitly, a branch handler can call
     * {@link ProtoRoutingControl#switchRoute(String)} to move to another branch.</p>
     * @param name routing node name
     * @param protoConf node configuration such as queue capacities
     * @param routing router that chooses a branch based on context or inbound data
     * @param branches callback used to declare branch pipelines
     * @return the next builder view after appending this routing node
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextRouteAsStatic(String name, ProtoConfig protoConf, ProtoRoutingDataSelector<RCV_UP, SND_DOWN> routing, Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        return this.appendRoute(name, protoConf, new ProtoRoutingDuplex<>(ProtoRoutingMode.STATIC, routing), branches);
    }

    /**
     * Append a routing duplexer using static event routing with an explicit name.
     * <p>When a network event reaches this routing duplexer, {@code routing} is invoked to decide
     * which branch to enter based on the current event. The selected branch must come from the
     * branch pipelines declared in {@code branches}.</p>
     * <p>This route decision is based on network events and is cached after the first hit. To
     * switch explicitly, a branch handler can call
     * {@link ProtoRoutingControl#switchRoute(String)} to move to another branch.</p>
     * @param name routing node name
     * @param routing router that chooses a branch based on network events
     * @param branches callback used to declare branch pipelines
     * @return the next builder view after appending this routing node
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextRouteByEvent(String name, ProtoRoutingEventSelector routing, Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        return this.nextRouteByEvent(name, this.defaultConf, routing, branches);
    }

    /**
     * Append a routing duplexer using static event routing with an explicit name and config.
     * <p>When a network event reaches this routing duplexer, {@code routing} is invoked to decide
     * which branch to enter based on the current event. The selected branch must come from the
     * branch pipelines declared in {@code branches}.</p>
     * <p>Static event routing caches the first matching branch selection and reuses it on later
     * hits. To switch explicitly, a branch handler can call
     * {@link ProtoRoutingControl#switchRoute(String)} to move to another branch.</p>
     * @param name routing node name
     * @param protoConf node configuration such as queue capacities
     * @param routing router that chooses a branch based on network events
     * @param branches callback used to declare branch pipelines
     * @return the next builder view after appending this routing node
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextRouteByEvent(String name, ProtoConfig protoConf, ProtoRoutingEventSelector routing, Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        return this.appendRoute(name, protoConf, new ProtoRoutingDuplex<>(routing), branches);
    }

    /**
     * Append a routing duplexer using realtime data routing with an explicit name.
     * <p>Each time inbound data reaches this routing duplexer, {@code routing} is invoked to decide
     * again which branch to enter based on the current context and current data. The selected
     * branch must come from the branch pipelines declared in {@code branches}.</p>
     * <p>Realtime routing does not cache branch results, so the active branch may be recomputed on
     * every visit to the routing node.</p>
     * @param name routing node name
     * @param routing router that chooses a branch based on context or inbound data
     * @param branches callback used to declare branch pipelines
     * @return the next builder view after appending this routing node
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextRouteAsRealtime(String name, ProtoRoutingDataSelector<RCV_UP, SND_DOWN> routing, Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        return this.nextRouteAsRealtime(name, this.defaultConf, routing, branches);
    }

    /**
     * Append a routing duplexer using realtime data routing with an explicit name and config.
     * <p>Each time inbound data reaches this routing duplexer, {@code routing} is invoked to decide
     * again which branch to enter based on the current context and current data. The selected
     * branch must come from the branch pipelines declared in {@code branches}.</p>
     * <p>Realtime routing does not cache branch results, so each hit triggers a fresh branch
     * selection.</p>
     * @param name routing node name
     * @param protoConf node configuration such as queue capacities
     * @param routing router that chooses a branch based on context or inbound data
     * @param branches callback used to declare branch pipelines
     * @return the next builder view after appending this routing node
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextRouteAsRealtime(String name, ProtoConfig protoConf, ProtoRoutingDataSelector<RCV_UP, SND_DOWN> routing, Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        return this.appendRoute(name, protoConf, new ProtoRoutingDuplex<>(ProtoRoutingMode.REALTIME, routing), branches);
    }

    /**
     * Append a partition duplexer using partition routing with an explicit name.
     * <p>When inbound data reaches this partition duplexer, {@code routing} is invoked to compute
     * the {@link PartitionKey} for the current data, and the data is then delivered into the
     * partition sub-pipeline associated with that key.</p>
     * <p>The partition sub-pipelines keep independent context and handler state for different
     * partition keys, while the same partition key continuously reuses the same partition instance.</p>
     * <p>If you need to read the current partition ID inside a partition sub-pipeline, use
     * {@link PartitionKey#findKey(ProtoContext)} or read {@link PartitionKey} directly through
     * {@link ProtoContext#context(Class)}.</p>
     * @param name partition node name
     * @param routing partition selector
     * @param initializer callback used to declare the internal partition pipeline
     * @return the builder view after appending this partition node
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextPartition(String name, ProtoPartitionSelector routing, Consumer<ProtoPartitionBuilder<RCV_UP, SND_DOWN>> initializer) {
        return this.nextPartition(name, this.defaultConf, routing, initializer);
    }

    /**
     * Append a partition duplexer using partition routing with an explicit name and config.
     * <p>When inbound data reaches this partition duplexer, {@code routing} is invoked to compute
     * the {@link PartitionKey} for the current data, and the data is then delivered into the
     * partition sub-pipeline associated with that key.</p>
     * <p>The partition sub-pipelines keep independent context and handler state for different
     * partition keys, while the same partition key continuously reuses the same partition instance.</p>
     * <p>If you need to read the current partition ID inside a partition sub-pipeline, use
     * {@link PartitionKey#findKey(ProtoContext)} or read {@link PartitionKey} directly through
     * {@link ProtoContext#context(Class)}.</p>
     * @param name partition node name
     * @param protoConf node configuration such as queue capacities
     * @param routing partition selector
     * @param initializer callback used to declare the internal partition pipeline
     * @return the builder view after appending this partition node
     */
    public ProtoBuilder<RCV_UP, SND_DOWN> nextPartition(String name, ProtoConfig protoConf, ProtoPartitionSelector routing, Consumer<ProtoPartitionBuilder<RCV_UP, SND_DOWN>> initializer) {
        Objects.requireNonNull(name, "name is null.");
        Objects.requireNonNull(protoConf, "protoConf is null.");
        var partition = new PartitionBuilder<RCV_UP, SND_DOWN>(routing);
        initializer.accept(partition);
        this.context.addLast(name, protoConf, partition.build());
        return this;
    }

    private ProtoBuilder<RCV_UP, SND_DOWN> appendRoute(String name, ProtoConfig protoConf, ProtoRoutingDuplex<RCV_UP, SND_DOWN> duplexer,//
            Consumer<ProtoRoutingBuilder<RCV_UP, SND_DOWN>> branches) {
        Objects.requireNonNull(name, "name is null.");
        Objects.requireNonNull(protoConf, "protoConf is null.");
        branches.accept(new RoutingBuilder<>(this.defaultConf, duplexer));
        this.context.addLast(name, protoConf, duplexer);
        return this;
    }

    private record RoutingBuilder<IN, OUT>(ProtoConfig defaultConf, ProtoRoutingDuplex<IN, OUT> duplexer) implements ProtoRoutingBuilder<IN, OUT> {

        @Override
        public ProtoRoutingBuilder<IN, OUT> branchByInitializer(String name, ProtoInitializer initializer) {
            this.duplexer.addBranch(name, initializer);
            return this;
        }

        @Override
        public ProtoRoutingControl control() {
            return this.duplexer.getControl();
        }

        @Override
        public ProtoRoutingBuilder<IN, OUT> branch(String name, Consumer<ProtoBuilder<IN, OUT>> branchBuilder) {
            Objects.requireNonNull(branchBuilder, "branchBuilder is null.");

            // A route receives its own build context once its parent pipeline is initialized.
            ProtoConfig config = this.defaultConf;
            return this.branchByInitializer(name, ctx -> branchBuilder.accept(ctx.withConfig(config)));
        }

        @Override
        public ProtoDuplex<IN, ?, ?, OUT> build() {
            return this.duplexer;
        }
    }

    private static final class PartitionBuilder<IN, OUT> implements ProtoPartitionBuilder<IN, OUT> {
        private final ProtoPartitionDuplex<IN, OUT> duplexer;
        private       ProtoPartitionPolicy          policy;
        private       ProtoInitializer              partitionInitializer;
        private       ProtoInitializer              defaultInitializer;

        private PartitionBuilder(ProtoPartitionSelector selector) {
            this.duplexer = new ProtoPartitionDuplex<>(selector);
        }

        @Override
        public ProtoPartitionBuilder<IN, OUT> policy(ProtoPartitionPolicy policy) {
            this.policy = Objects.requireNonNull(policy, "policy is null.");
            return this;
        }

        @Override
        public ProtoPartitionBuilder<IN, OUT> byInitializer(ProtoInitializer initializer) {
            this.partitionInitializer = Objects.requireNonNull(initializer, "initializer is null.");
            return this;
        }

        @Override
        public ProtoPartitionBuilder<IN, OUT> byDefault(ProtoInitializer initializer) {
            this.defaultInitializer = Objects.requireNonNull(initializer, "initializer is null.");
            return this;
        }

        @Override
        public ProtoPartitionControl control() {
            return this.duplexer.getControl();
        }

        @Override
        public ProtoDuplex<IN, IN, OUT, OUT> build() {
            this.duplexer.configDuplexer(this.policy, this.partitionInitializer, this.defaultInitializer);
            return this.duplexer;
        }
    }
}
