/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.Arrays;
import net.hasor.cobble.concurrent.future.BasicFuture;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QuicPathValidationBudgetTest {
    @Test
    public void oneFullProbeRetryKeepsBothSentTokensAndTheOriginalDeadline() {
        for (boolean lateFirstResponse : new boolean[] { false, true }) {
            QuicPathValidator validator = new QuicPathValidator();
            BasicFuture<Long> validation = new BasicFuture<>();
            byte[] first = validator.initiateChallenge(validation, 2000);
            validator.challengeSent(first, 1200);
            long sent = System.nanoTime();
            assertNull(validator.prepareProbeRetry(sent + 1_000_000_000L));
            byte[] retry = validator.prepareProbeRetry(sent + 2_000_000_000L);
            assertNotNull(retry);
            assertFalse(Arrays.equals(first, retry));
            byte[] secondToken = Arrays.copyOfRange(retry, 1, 9);
            assertFalse(validator.matchesSentChallenge(secondToken));
            validator.challengeSent(retry, 1200);
            assertTrue(validator.matchesSentChallenge(secondToken));
            assertNull(validator.prepareProbeRetry(sent + 4_000_000_000L));
            byte[] firstToken = Arrays.copyOfRange(first, 1, 9);
            if (lateFirstResponse) {
                validator.onPathResponse(firstToken);
                assertTrue(validation.isDone());
                assertNull(validation.getCause());
            } else {
                validator.checkTimeouts(sent + 5_000_000_000L);
                assertFalse(validation.isDone());
                validator.checkTimeouts(sent + 6_000_000_000L);
                assertInstanceOf(java.util.concurrent.TimeoutException.class, validation.getCause());
            }
            assertFalse(validator.matchesSentChallenge(firstToken));
            assertFalse(validator.matchesSentChallenge(secondToken));
        }
    }

    @Test
    public void shortResponsePreservesOutstandingExpandedProbeInEitherOrder() {
        for (boolean firstIsShort : new boolean[] { true, false }) {
            QuicPathValidator validator = new QuicPathValidator();
            validator.onMigrationStart(null);
            BasicFuture<Long> validation = new BasicFuture<>();
            byte[] first = validator.initiateChallenge(validation, 2000);
            validator.challengeSent(first, firstIsShort ? 1199 : 1200);
            byte[] second = validator.prepareProbeRetry(System.nanoTime() + 2_000_000_000L);
            assertNotNull(second);
            validator.challengeSent(second, firstIsShort ? 1200 : 1199);

            byte[] shortResponse = Arrays.copyOfRange(firstIsShort ? first : second, 1, 9);
            assertNull(validator.onPathResponse(shortResponse));
            assertFalse(validator.awaitingAddressValidation());
            assertFalse(validator.isValidated());
            assertFalse(validation.isDone());
            assertTrue(validator.hasPendingChallenge());

            byte[] fullResponse = Arrays.copyOfRange(firstIsShort ? second : first, 1, 9);
            validator.onPathResponse(fullResponse);
            assertTrue(validator.isValidated());
            assertTrue(validation.isDone());
            assertNull(validation.getCause());
            assertFalse(validator.hasPendingChallenge());
        }
    }

    @Test
    public void longPathValidationTimeoutKeepsTheFullThreePtoBudget() {
        QuicPathValidator validator = new QuicPathValidator();
        BasicFuture<Long> validation = new BasicFuture<>();
        long ptoMillis = (long) Integer.MAX_VALUE + 10_000;
        validator.initiateChallenge(validation, ptoMillis);
        long now = System.nanoTime();
        validator.checkTimeouts(now + (3 * ptoMillis - 1000) * 1_000_000);
        assertFalse(validation.isDone());
        validator.checkTimeouts(now + 3 * ptoMillis * 1_000_000);
        assertInstanceOf(java.util.concurrent.TimeoutException.class, validation.getCause());
    }

    @Test
    public void onlyPaddingConnectionIdAndPathFramesAreProbing() throws Exception {
        byte[] probes = new byte[1 + 9 + 9 + 22];
        probes[1] = QuicFrameType.PATH_RESPONSE;
        probes[10] = QuicFrameType.PATH_CHALLENGE;
        probes[19] = QuicFrameType.NEW_CONNECTION_ID;
        probes[20] = 1;
        probes[22] = 2;
        assertFalse(QuicPacket.containsNonProbingFrame(probes));
        byte[] mixed = Arrays.copyOf(probes, probes.length + 1);
        mixed[probes.length] = QuicFrameType.PING;
        assertTrue(QuicPacket.containsNonProbingFrame(mixed));
        assertTrue(QuicPacket.containsNonProbingFrame(new byte[] { 2, 0, 0, 0, 0 }));
        QuicException truncated = assertThrows(QuicException.class, () -> QuicPacket.containsNonProbingFrame(Arrays.copyOf(probes, probes.length - 1)));
        assertEquals(7, truncated.getErrorCode());
        assertEquals(QuicFrameType.NEW_CONNECTION_ID, QuicException.triggeringFrame(truncated));
        byte[] unknownType = Arrays.copyOf(probes, probes.length + 1);
        unknownType[probes.length] = 0x40;
        assertEquals(0, QuicException.triggeringFrame(assertThrows(QuicException.class, () -> QuicPacket.containsNonProbingFrame(unknownType))));
    }

    @Test
    public void unvalidatedPathHasExactThreeTimesBudget() {
        QuicPathValidator validator = new QuicPathValidator();
        validator.onMigrationStart(null);
        assertFalse(validator.canSendBytes(1));
        validator.recordIncoming(10);

        assertTrue(validator.canSendBytes(30));
        assertFalse(validator.canSendBytes(31));
        validator.recordOutgoing(30);
        assertFalse(validator.canSendBytes(1));
        validator.recordIncoming(1);

        assertTrue(validator.canSendBytes(3));
        assertFalse(validator.canSendBytes(4));
    }

    @Test
    public void aPreviousPathResponseCannotValidateANewPath() {
        QuicPathValidator validator = new QuicPathValidator();
        validator.onMigrationStart(null);
        BasicFuture<Long> previous = new BasicFuture<>();
        byte[] old = validator.initiateChallenge(previous, 1000);
        validator.recordIncoming(100);

        validator.onMigrationStart(null);

        assertTrue(previous.isCancelled());
        assertNull(validator.onPathResponse(Arrays.copyOfRange(old, 1, 9)));
        assertFalse(validator.canSendBytes(1));

        byte[] current = validator.initiateChallenge(null, 1000);
        validator.challengeSent(current, 1200);
        assertNull(validator.onPathResponse(Arrays.copyOfRange(current, 1, 9)));
        assertTrue(validator.canSendBytes(65535));
    }

    @Test
    public void shortProbeValidatesAddressThenRequiresFreshMtuProbe() {
        QuicPathValidator validator = new QuicPathValidator();
        validator.onMigrationStart(null);
        BasicFuture<Long> validation = new BasicFuture<>();
        byte[] small = validator.initiateChallenge(validation, 1000);
        byte[] response = Arrays.copyOfRange(small, 1, 9);
        assertNull(validator.onPathResponse(response));
        assertFalse(validator.canSendBytes(1));
        validator.challengeSent(small, 1199);
        byte[] expanded = validator.onPathResponse(response);
        assertNotNull(expanded);
        assertFalse(Arrays.equals(small, expanded));
        assertTrue(validator.canSendBytes(1200));
        assertFalse(validation.isDone());
        validator.challengeSent(expanded, 1200);
        assertNull(validator.onPathResponse(response));
        assertFalse(validation.isDone());
        validator.onPathResponse(Arrays.copyOfRange(expanded, 1, 9));
        assertTrue(validation.isDone());
        assertFalse(validator.hasPendingChallenge());
    }

    @Test
    public void replacementTimeoutAndCloseSettleOnlyCurrentCaller() {
        QuicPathValidator validator = new QuicPathValidator();
        BasicFuture<Long> previous = new BasicFuture<>();
        byte[] old = validator.initiateChallenge(previous, 1000);
        validator.challengeSent(old, 1200);
        BasicFuture<Long> current = new BasicFuture<>();
        validator.initiateChallenge(current, 1000);
        assertTrue(previous.isCancelled());
        validator.onPathResponse(Arrays.copyOfRange(old, 1, 9));
        assertFalse(current.isDone());
        validator.checkTimeouts(System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(4));
        assertInstanceOf(java.util.concurrent.TimeoutException.class, current.getCause());
        assertFalse(validator.hasPendingChallenge());
        BasicFuture<Long> closing = new BasicFuture<>();
        validator.initiateChallenge(closing, 1000);
        Exception cause = new Exception("closed");
        validator.close(cause);
        assertSame(cause, closing.getCause());
    }

    @Test
    public void invalidAccountingCannotCreateSendCredit() {
        QuicPathValidator validator = new QuicPathValidator();
        validator.onMigrationStart(null);
        validator.recordIncoming(-100);
        validator.recordOutgoing(-100);

        assertFalse(validator.canSendBytes(1));
        assertFalse(validator.canSendBytes(-1));
        validator.recordIncoming(Integer.MAX_VALUE);
        assertTrue(validator.canSendBytes(Integer.MAX_VALUE));
        validator.recordOutgoing(Integer.MAX_VALUE);
        validator.recordOutgoing(Integer.MAX_VALUE);
        validator.recordOutgoing(Integer.MAX_VALUE);
        assertFalse(validator.canSendBytes(1));
    }
}
