/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.pipeline;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class ProtoBuilderInitializerTest {
    @Test
    public void nestedInitializerRunsInPlaceInBothDirections() throws Throwable {
        ProtoInitializer middle = ctx -> ctx.nextDuplex("middle", append("b"), append("B"));
        ProtoInitializer pipeline = ctx -> ctx //
                .nextDuplex("first", append("a"), append("A")) //
                .nextInitializer(middle) //
                .nextDuplex("last", append("c"), append("C"));

        try (NetManager manager = new NetManager()) {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), pipeline, VrtSoConfig.asDefault());
            assertArrayEquals(new Object[] { "in-abc" }, channel.receiveDataAndReturning("in-"));
            assertArrayEquals(new Object[] { "out-CBA" }, channel.sendDataAndReturning("out-"));
        }
    }

    @Test
    public void typedInitializerChangesBothTypesForFollowingHandlers() throws Throwable {
        ProtoHandler<Integer, String> decode = map(Object::toString);
        ProtoHandler<String, Integer> encode = map(Integer::valueOf);
        ProtoInitializer numbers = ctx -> ctx.nextDuplex("number", decode, encode);
        ProtoInitializer pipeline = ctx -> ctx //
                .nextInitializer(String.class, String.class, numbers) //
                .nextDuplex("text", append("!"), append("0"));

        try (NetManager manager = new NetManager()) {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), pipeline, VrtSoConfig.asDefault());
            assertArrayEquals(new Object[] { "42!" }, channel.receiveDataAndReturning(42));
            assertArrayEquals(new Object[] { 420 }, channel.sendDataAndReturning("42"));
        }
    }

    @Test
    public void reusedInitializerRunsImmediatelyOncePerConnectionContext() throws Exception {
        List<ProtoBuildContext> contexts = new ArrayList<>();
        ProtoInitializer pipeline = ctx -> {
            int index = contexts.size();
            ctx.nextInitializer(contexts::add);
            assertSame(ctx, contexts.get(index));
        };

        try (NetManager manager = new NetManager()) {
            ProtoContextCapture first = new ProtoContextCapture();
            ProtoContextCapture second = new ProtoContextCapture();
            manager.connectSync(new VrtSocketAddress(1), first.wrap(pipeline), VrtSoConfig.asDefault());
            manager.connectSync(new VrtSocketAddress(2), second.wrap(pipeline), VrtSoConfig.asDefault());
            assertEquals(2, contexts.size());
            assertSame(first.context(), contexts.get(0));
            assertSame(second.context(), contexts.get(1));
            assertNotSame(first.context(), second.context());
        }
    }

    @Test
    public void routeInitializesItsOwnContextAfterTheParentIsConfigured() throws Throwable {
        List<String> order = new ArrayList<>();
        ProtoInitializer pipeline = parent -> {
            parent.<String, String>nextRouteAsStatic("route", "text", routes -> {
                routes.branch("text", branch -> {
                    branch.nextInitializer(child -> {
                        assertNotSame(parent, child);
                        assertSame(parent.getChannel(), child.getChannel());
                        order.add("child");
                    }).nextDuplex("text", append("b"), append("B"));
                });
            }).nextDuplex("tail", append("c"), append("C"));
            order.add("parent");
        };

        try (NetManager manager = new NetManager()) {
            VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), pipeline, VrtSoConfig.asDefault());
            assertEquals(List.of("parent", "child"), order);
            assertArrayEquals(new Object[] { "in-bc" }, channel.receiveDataAndReturning("in-"));
            assertArrayEquals(new Object[] { "out-CB" }, channel.sendDataAndReturning("out-"));
        }
    }

    @Test
    public void nullArgumentsAreRejectedWhenAppending() throws Exception {
        ProtoInitializer initializer = ctx -> fail("Invalid arguments must be rejected before installation");
        try (NetManager manager = new NetManager()) {
            manager.connectSync(new VrtSocketAddress(1), ctx -> {
                assertThrows(NullPointerException.class, () -> ctx.nextInitializer(null));
                assertThrows(NullPointerException.class, () -> ctx.nextInitializer(null, String.class, initializer));
                assertThrows(NullPointerException.class, () -> ctx.nextInitializer(String.class, null, initializer));
                assertThrows(NullPointerException.class, () -> ctx.nextInitializer(String.class, String.class, null));
            }, VrtSoConfig.asDefault());
        }
    }

    @Test
    public void configurationStopsAtFirstFailureAndPropagatesIt() throws Exception {
        IllegalStateException failure = new IllegalStateException("initializer failed");
        ProtoInitializer pipeline = ctx -> ctx.nextInitializer(step -> {
            throw failure;
        }).nextInitializer(step -> fail("Unexpected step after failure"));

        try (NetManager manager = new NetManager()) {
            manager.connectSync(new VrtSocketAddress(1), ctx -> {
                assertSame(failure, assertThrows(IllegalStateException.class, () -> pipeline.config(ctx)));
            }, VrtSoConfig.asDefault());
        }
    }

    private static ProtoHandler<String, String> append(String suffix) {
        return map(value -> value + suffix);
    }

    private static <IN, OUT> ProtoHandler<IN, OUT> map(Function<IN, OUT> transform) {
        return (context, src, dst) -> {
            while (src.hasMore() && dst.hasSlot()) {
                dst.offerMessage(transform.apply(src.takeMessage()));
            }
            return ProtoStatus.Next;
        };
    }
}
