/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;
import org.opentest4j.MultipleFailuresError;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder.request;

public class SoSndTestResourcesTest {
    @Test
    public void completedAndFailedTasksReleaseOnlyTheirOwnReferences() {
        TestExecutionSummary summary = run(CompletedAndFailedTasks.class);
        assertEquals(2, summary.getTestsStartedCount());
        assertEquals(2, summary.getTestsSucceededCount());
        assertEquals(0, summary.getTestsFailedCount());
        assertTrue(CompletedAndFailedTasks.completedSource.isFree());
        assertTrue(CompletedAndFailedTasks.failedSource.isFree());
    }

    @Test
    public void abandonedTaskFailsBeforeFallbackReleasesIt() {
        MultipleFailuresError failure = assertInstanceOf(MultipleFailuresError.class, runFailure(AbandonedTask.class));
        assertEquals(2, failure.getFailures().size());
        assertTrue(failure.getFailures().get(0).getMessage().contains("fixture abandoned an unfinished send"));
        assertTrue(failure.getFailures().get(1).getMessage().contains("send retained a fixture-owned reference"));
        assertTrue(AbandonedTask.source.isFree());
    }

    @Test
    public void cleanupPreservesTheOriginalFailure() {
        Throwable failure = runFailure(FailingBody.class);
        assertSame(FailingBody.original, failure);
        assertTrue(FailingBody.source.isFree());
    }

    @Test
    public void extraReferencesAreReportedWithoutBeingDrained() {
        try {
            assertInstanceOf(AssertionError.class, runFailure(ExtraReference.class));
            assertEquals(1, ExtraReference.source.refCnt());
        } finally {
            if (ExtraReference.source != null) {
                ExtraReference.source.release();
            }
        }
    }

    @Test
    public void cleanupFailuresAreAttachedToTheOriginalTestFailure() {
        Throwable failure = runFailure(FailingAbandonedTask.class);
        assertSame(FailingAbandonedTask.original, failure);
        assertEquals(1, failure.getSuppressed().length);
        MultipleFailuresError cleanup = assertInstanceOf(MultipleFailuresError.class, failure.getSuppressed()[0]);
        assertEquals(2, cleanup.getFailures().size());
        assertTrue(FailingAbandonedTask.source.isFree());
    }

    private static Throwable runFailure(Class<?> fixture) {
        TestExecutionSummary summary = run(fixture);
        assertEquals(1, summary.getTestsStartedCount());
        assertEquals(1, summary.getTestsFailedCount());
        assertEquals(1, summary.getFailures().size());
        return summary.getFailures().get(0).getException();
    }

    private static TestExecutionSummary run(Class<?> fixture) {
        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        try (var session = LauncherFactory.openSession()) {
            session.getLauncher().execute(request().selectors(selectClass(fixture)).build(), listener);
        }

        TestExecutionSummary summary = listener.getSummary();
        assertEquals(summary.getTestsFoundCount(), summary.getTestsStartedCount());
        return summary;
    }

    @Tag("test-fixture")
    static class CompletedAndFailedTasks {
        static ByteBuf            completedSource;
        static ByteBuf            failedSource;
        @RegisterExtension
        final  SoSndTestResources resources = new SoSndTestResources();

        @Test
        public void completed() {
            completedSource = ByteBuf.wrap(new byte[] { 1 });
            this.resources.create(1, new ByteBuf[] { completedSource }).completed();
            assertEquals(1, completedSource.refCnt());
        }

        @Test
        public void failed() {
            failedSource = ByteBuf.wrap(new byte[] { 1 });
            this.resources.create(1, new ByteBuf[] { failedSource }).failed(new IllegalStateException("cancel"));
            assertEquals(1, failedSource.refCnt());
        }
    }

    @Tag("test-fixture")
    static class AbandonedTask {
        static ByteBuf            source;
        @RegisterExtension
        final  SoSndTestResources resources = new SoSndTestResources();

        @Test
        public void execute() {
            source = ByteBuf.wrap(new byte[] { 1 });
            this.resources.create(1, new ByteBuf[] { source });
        }
    }

    @Tag("test-fixture")
    static class FailingBody {
        static AssertionError     original;
        static ByteBuf            source;
        @RegisterExtension
        final  SoSndTestResources resources = new SoSndTestResources();

        @Test
        public void execute() {
            original = new AssertionError("test failed after sending");
            source = ByteBuf.wrap(new byte[] { 1 });
            this.resources.create(1, new ByteBuf[] { source }).completed();
            throw original;
        }
    }

    @Tag("test-fixture")
    static class ExtraReference {
        static ByteBuf            source;
        @RegisterExtension
        final  SoSndTestResources resources = new SoSndTestResources();

        @Test
        public void execute() {
            source = ByteBuf.wrap(new byte[] { 1 });
            SoSndData task = this.resources.create(1, new ByteBuf[] { source });
            source.retain();
            task.completed();
        }
    }

    @Tag("test-fixture")
    static class FailingAbandonedTask {
        static AssertionError     original;
        static ByteBuf            source;
        @RegisterExtension
        final  SoSndTestResources resources = new SoSndTestResources();

        @Test
        public void execute() {
            original = new AssertionError("test failed before completing send");
            source = ByteBuf.wrap(new byte[] { 1 });
            this.resources.create(1, new ByteBuf[] { source });
            throw original;
        }
    }
}
