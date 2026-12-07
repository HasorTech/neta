/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.node;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class RaftClientRequestsTest {
    @Test
    void applyingAProposalReleasesItsPermitBeforeRunningFutureCallbacks() {
        var requests = new RaftClientRequests();
        var proposal = admitAndFill(requests);
        requests.trackProposal(8, proposal);
        var nextRequest = new AtomicReference<PendingOperation<Long>>();
        proposal.future().onCompleted(index -> nextRequest.set(requests.tryAdmit(null, 0, null)));

        requests.applied(7);
        assertFalse(proposal.future().isDone());
        assertNull(requests.tryAdmit(null, 0, null));
        requests.applied(8);
        assertEquals(8L, proposal.future().getResult());
        assertNotNull(nextRequest.get());

        requests.applied(8);
        proposal.fail(new IllegalStateException("already applied"));
        assertNull(requests.tryAdmit(null, 0, null));
    }

    @Test
    void failingAProposalDetachesItAndReleasesItsPermitBeforeRunningFutureCallbacks() {
        var requests = new RaftClientRequests();
        var proposal = admitAndFill(requests);
        requests.trackProposal(8, proposal);
        var nextRequest = new AtomicReference<PendingOperation<Long>>();
        proposal.future().onFailed(failure -> nextRequest.set(requests.tryAdmit(null, 0, null)));

        var reason = new IllegalStateException("leadership lost");
        requests.failProposals(reason);
        assertSame(reason, proposal.future().getCause());
        assertNotNull(nextRequest.get());

        requests.failProposals(reason);
        requests.applied(8);
        assertNull(requests.tryAdmit(null, 0, null));
    }

    private PendingOperation<Long> admitAndFill(RaftClientRequests requests) {
        PendingOperation<Long> first = requests.tryAdmit(null, 0, index -> index);
        assertNotNull(first);
        for (int i = 1; i < RaftClientRequests.MAX_PENDING; i++) {
            assertNotNull(requests.tryAdmit(null, 0, null));
        }
        return first;
    }
}
