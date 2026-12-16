/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class ProtoInvocationStateTest {
    @Test
    public void receiveAbortCannotInvalidateFarewellOutput() throws Throwable {
        verifySendRecovery(true, ProtoStatus.Next, ProtoStatus.Abort, ProtoStatus.Next);
    }

    @Test
    public void sendAbortSurvivesSuccessfulSendRecovery() throws Throwable {
        verifySendRecovery(false, ProtoStatus.Abort, ProtoStatus.Next, ProtoStatus.Abort);
    }

    @Test
    public void sendRecoveryCanAbortTheSend() throws Throwable {
        verifySendRecovery(false, ProtoStatus.Next, ProtoStatus.Abort, ProtoStatus.Abort);
    }

    private void verifySendRecovery(boolean recoverInput, ProtoStatus first, ProtoStatus recovered, ProtoStatus expected) throws Throwable {
        try (NetManager manager = new NetManager()) {
            ProtoContextCapture pipeline = new ProtoContextCapture();
            List<Boolean> directions = new ArrayList<>();
            ProtoDuplex<Object, Object, Object, Object> codec = (context, receive, rcvUp, rcvDown, sndUp, sndDown) -> {
                directions.add(receive);
                if (!receive && sndUp.hasMore()) {
                    sndDown.offerMessage(sndUp.takeMessage());
                    pipeline.service().registerRecovery(recoverInput);
                    return first;
                }

                // A recovery pass can produce transport output even when it aborts input.
                sndDown.offerMessage("farewell");
                return recovered;
            };
            NetChannel channel = manager.connectSync(new VrtSocketAddress(0), pipeline.wrap(stack -> stack.addLast(codec)), VrtSoConfig.asServer());
            ChainResult result = channel.protoStack.onSnd(pipeline.service(), null, new Object[] { "accepted" }, null);

            assertEquals(List.of(false, recoverInput), directions);
            assertNull(result.getError());
            assertArrayEquals(new Object[] { "accepted", "farewell" }, result.takeData());
            assertEquals(expected, result.getStatus());
        }
    }

    @Test
    public void nestedCallbacksRestoreDirectionAndErrorsOnReuse() throws Exception {
        try (NetManager manager = new NetManager()) {
            ProtoContextCapture pipeline = new ProtoContextCapture();
            manager.connectSync(new VrtSocketAddress(186), pipeline::capture, VrtSoConfig.asServer());
            ProtoContextService context = pipeline.service();
            Exception input = new Exception("outer");
            Exception output = new Exception("nested");

            // Repeat the same call stack using the frames released by the first pass.
            for (int pass = 0; pass < 2; pass++) {
                context.beginRcv(input);
                try {
                    context.beginSnd(output);
                    try {
                        context.beginRcv(null);
                        try {
                            assertTrue(context.isRcv());
                            assertFalse(context.isSnd());
                            assertNull(context.getRcvError());
                            assertNull(context.getSndError());
                            context.registerRecovery(true);
                            assertFalse(context.canDrainRecovery());
                        } finally {
                            context.end();
                        }
                        assertTrue(context.isSnd());
                        assertSame(output, context.getSndError());
                        assertFalse(context.canDrainRecovery());
                    } finally {
                        context.end();
                    }
                    assertTrue(context.isRcv());
                    assertSame(input, context.getRcvError());
                    assertTrue(context.canDrainRecovery());
                    assertEquals(ProtoRecoveryState.RECOVERY_RCV, context.beginRecovery());
                    context.endRecovery();
                } finally {
                    context.end();
                }

                assertFalse(context.isRcv());
                assertFalse(context.isSnd());
                assertFalse(context.canDrainRecovery());
            }
        }
    }
}
