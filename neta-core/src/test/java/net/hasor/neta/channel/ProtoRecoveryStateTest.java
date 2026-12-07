/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ProtoRecoveryStateTest {
    @Test
    public void emptyQueriesShouldNotAllocateBranchMaps() {
        ProtoRecoveryState[] states = new ProtoRecoveryState[512];
        Arrays.setAll(states, index -> new ProtoRecoveryState());
        Assertions.assertTrue(emptyQueries(new ProtoRecoveryState[] { new ProtoRecoveryState() }));

        java.lang.management.ThreadMXBean runtime = ManagementFactory.getThreadMXBean();
        if (runtime instanceof ThreadMXBean allocations && allocations.isThreadAllocatedMemoryEnabled()) {
            allocations.getCurrentThreadAllocatedBytes();
            long before = allocations.getCurrentThreadAllocatedBytes();
            boolean empty = emptyQueries(states);
            long allocated = allocations.getCurrentThreadAllocatedBytes() - before;

            Assertions.assertTrue(empty);
            // Allow incidental JVM allocations while detecting even one new map per state.
            Assertions.assertTrue(allocated <= 1024, "empty recovery lookups allocated " + allocated + " bytes");
        } else {
            Assertions.assertTrue(emptyQueries(states));
        }
    }

    private static boolean emptyQueries(ProtoRecoveryState[] states) {
        boolean empty = true;
        for (ProtoRecoveryState state : states) {
            empty &= !state.hasRecovery();
            empty &= !state.hasRecovery(true, "owner", "branch");
            empty &= !state.hasRecovery(false, "owner", "branch");
            empty &= state.activeRecovery(true, "owner") == null;
            empty &= state.activeRecovery(false, "owner") == null;
        }
        return empty;
    }

    @Test
    public void branchRecoveryShouldMoveFromPendingToActive() {
        ProtoRecoveryState state = new ProtoRecoveryState();
        ProtoRecoveryState source = new ProtoRecoveryState();
        source.setupSource("owner", "branch");

        state.registerRecovery(source, true);

        Assertions.assertTrue(state.hasRecovery());
        Assertions.assertTrue(state.hasRecovery(true, "owner", "branch"));

        Assertions.assertEquals(ProtoRecoveryState.RECOVERY_RCV, state.beginRecovery());
        Assertions.assertEquals("branch", state.activeRecovery(true, "owner"));
        Assertions.assertTrue(state.hasRecovery(true, "owner", "branch"));

        state.endRecovery();

        Assertions.assertNull(state.activeRecovery(true, "owner"));
        Assertions.assertFalse(state.hasRecovery());
    }

    @Test
    public void siblingPartitionRecoveriesDoNotOverwriteEachOther() {
        for (boolean receive : new boolean[] { false, true }) {
            ProtoRecoveryState state = new ProtoRecoveryState();
            ProtoRecoveryState first = new ProtoRecoveryState();
            ProtoRecoveryState second = new ProtoRecoveryState();
            first.setupSource("partitions", "first");
            second.setupSource("partitions", "second");
            state.registerRecovery(first, receive);
            state.registerRecovery(second, receive);
            state.registerRecovery(first, receive);

            Assertions.assertTrue(state.hasRecovery(receive, "partitions", "first"));
            Assertions.assertTrue(state.hasRecovery(receive, "partitions", "second"));
            state.beginRecovery();

            Assertions.assertTrue(state.hasRecovery(receive, "partitions", "first"));
            Assertions.assertTrue(state.hasRecovery(receive, "partitions", "second"));
            state.endRecovery();

            Assertions.assertFalse(state.hasRecovery());
            Assertions.assertFalse(state.hasRecovery(receive, "partitions", "first"));
            Assertions.assertFalse(state.hasRecovery(receive, "partitions", "second"));
        }
    }
}
