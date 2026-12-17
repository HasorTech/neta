package net.hasor.neta.bytebuf;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder.request;

public class ByteBufTestResourcesTest {
    @Test
    public void failureStillReleasesTheOwnedReference() {
        Throwable failure = runFailure(FailingBody.class);
        assertSame(FailingBody.original, failure);
        assertEquals(0, FailingBody.owned.refCnt());
    }

    @Test
    public void extraReferenceFailsWithoutConsumingTheOtherOwner() {
        try {
            runFailure(ExtraReference.class);
            assertEquals(1, ExtraReference.observer.refCnt());
        } finally {
            if (ExtraReference.observer != null) {
                ExtraReference.observer.release();
            }
        }
    }

    @Test
    public void prematurelyReleasedReferenceIsNotSilentlyAccepted() {
        assertInstanceOf(AssertionError.class, runFailure(PrematureRelease.class));
    }

    @Test
    public void anUnregisteredAllocationFailsTheBalanceCheck() {
        try {
            assertInstanceOf(AssertionError.class, runFailure(UnregisteredAllocation.class));
            assertEquals(1, UnregisteredAllocation.unowned.refCnt());
        } finally {
            if (UnregisteredAllocation.unowned != null) {
                UnregisteredAllocation.unowned.release();
            }
        }
    }

    @Test
    public void anEarlierExtensionFailureDoesNotInventAnAllocatorBaseline() {
        Throwable failure = runFailure(EarlierExtensionFailure.class);
        assertSame(EarlierExtensionFailure.original, failure);
        assertEquals(0, failure.getSuppressed().length);
    }

    private static Throwable runFailure(Class<?> fixture) {
        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        try (var session = LauncherFactory.openSession()) {
            session.getLauncher().execute(request().selectors(selectClass(fixture)).build(), listener);
        }

        TestExecutionSummary summary = listener.getSummary();
        assertEquals(1, summary.getTestsFoundCount());
        assertEquals(1, summary.getTestsStartedCount());
        assertEquals(1, summary.getTestsFailedCount());
        assertEquals(1, summary.getFailures().size());
        return summary.getFailures().get(0).getException();
    }

    @Tag("test-fixture")
    static class FailingBody {
        private static AssertionError       original;
        private static ByteBuf              owned;
        @RegisterExtension
        final          ByteBufTestResources resources = new ByteBufTestResources();

        FailingBody() {
            original = new AssertionError("body failed");
        }

        @Test
        void execute() {
            owned = this.resources.own(ByteBufAllocator.DEFAULT.heapBuffer(4));
            throw original;
        }
    }

    @Tag("test-fixture")
    static class ExtraReference {
        private static ByteBuf              observer;
        @RegisterExtension
        final          ByteBufTestResources resources = new ByteBufTestResources();

        @Test
        void execute() {
            observer = this.resources.own(ByteBufAllocator.DEFAULT.heapBuffer(4)).retain();
        }
    }

    @Tag("test-fixture")
    static class PrematureRelease {
        @RegisterExtension
        final ByteBufTestResources resources = new ByteBufTestResources();

        @Test
        void execute() {
            this.resources.own(ByteBufAllocator.DEFAULT.heapBuffer(4)).release();
        }
    }

    @Tag("test-fixture")
    static class UnregisteredAllocation {
        private static ByteBuf              unowned;
        @RegisterExtension
        final          ByteBufTestResources resources = new ByteBufTestResources();

        @Test
        void execute() {
            unowned = ByteBufAllocator.DEFAULT.heapBuffer(4);
        }
    }

    @Tag("test-fixture")
    static class EarlierExtensionFailure {
        private static AssertionError       original;
        @Order(1)
        @RegisterExtension
        final          BeforeEachCallback   earlier   = context -> {
            throw original;
        };
        @Order(2)
        @RegisterExtension
        final          ByteBufTestResources resources = new ByteBufTestResources();

        EarlierExtensionFailure() {
            original = new AssertionError("earlier extension failed");
        }

        @Test
        void execute() {
            fail("an earlier extension failure must prevent the test body");
        }
    }
}
