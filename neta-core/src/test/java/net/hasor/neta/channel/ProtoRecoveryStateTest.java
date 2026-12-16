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
        Object owner = new Object();
        state.registerRecovery(true, owner, "branch");

        Assertions.assertTrue(state.hasRecovery());
        Assertions.assertTrue(state.hasRecovery(true, owner, "branch"));

        Assertions.assertEquals(ProtoRecoveryState.RECOVERY_RCV, state.beginRecovery());
        Assertions.assertEquals("branch", state.activeRecovery(true, owner));
        Assertions.assertTrue(state.hasRecovery(true, owner, "branch"));

        state.endRecovery();

        Assertions.assertNull(state.activeRecovery(true, owner));
        Assertions.assertFalse(state.hasRecovery());
    }

    @Test
    public void siblingPartitionRecoveriesDoNotOverwriteEachOther() {
        for (boolean receive : new boolean[] { false, true }) {
            ProtoRecoveryState state = new ProtoRecoveryState();
            Object owner = new Object();
            state.registerRecovery(receive, owner, "first");
            state.registerRecovery(receive, owner, "second");
            state.registerRecovery(receive, owner, "first");

            Assertions.assertTrue(state.hasRecovery(receive, owner, "first"));
            Assertions.assertTrue(state.hasRecovery(receive, owner, "second"));
            state.beginRecovery();

            Assertions.assertTrue(state.hasRecovery(receive, owner, "first"));
            Assertions.assertTrue(state.hasRecovery(receive, owner, "second"));
            state.endRecovery();

            Assertions.assertFalse(state.hasRecovery());
            Assertions.assertFalse(state.hasRecovery(receive, owner, "first"));
            Assertions.assertFalse(state.hasRecovery(receive, owner, "second"));
        }
    }

    @Test
    public void callbacksDuringRecoveryBelongToTheNextPass() {
        ProtoRecoveryState state = new ProtoRecoveryState();
        Object owner = new Object();
        state.registerRecovery(true, owner, "first");
        Assertions.assertEquals(ProtoRecoveryState.RECOVERY_RCV, state.beginRecovery());
        try {
            state.registerRecovery(true, owner, "next");
            state.registerRecovery(false, owner, "reply");
            Assertions.assertTrue(state.hasRecovery());
            Assertions.assertTrue(state.isRecoveringReceive());
            Assertions.assertEquals("first", state.activeRecovery(true, owner));
            Assertions.assertNull(state.activeRecovery(false, owner));
        } finally {
            state.endRecovery();
        }

        Assertions.assertFalse(state.isRecoveringReceive());
        Assertions.assertFalse(state.hasRecovery(true, owner, "first"));
        Assertions.assertEquals(ProtoRecoveryState.RECOVERY_RCV | ProtoRecoveryState.RECOVERY_SND, state.beginRecovery());
        try {
            Assertions.assertFalse(state.hasRecovery());
            Assertions.assertEquals("next", state.activeRecovery(true, owner));
            Assertions.assertEquals("reply", state.activeRecovery(false, owner));
        } finally {
            state.endRecovery();
        }

        state.registerRecovery(false, null, null);
        Assertions.assertEquals(ProtoRecoveryState.RECOVERY_SND, state.beginRecovery());
        Assertions.assertFalse(state.hasRecovery(true, owner));
        Assertions.assertNull(state.activeRecovery(false, owner));
        state.endRecovery();
    }
}
