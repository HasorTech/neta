/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import net.hasor.cobble.StringUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

public class ByteBufInitializationTest {
    private static final String PACKAGE = "net.hasor.neta.bytebuf.";

    @TempDir
    Path output;

    @Test
    public void allocatorOptionsIgnoreCaseIndependentlyOfDefaultLocale() throws Exception {
        runProbe("pooled-direct", "-Duser.language=tr", "-Duser.country=TR", "-Dneta.bytebuf.type= PoOlEd ", "-Dneta.bytebuf.mem= DIREcT ");
        runProbe("unpooled-heap", "-Duser.language=tr", "-Duser.country=TR", "-Dneta.bytebuf.type= UnPoOlEd ", "-Dneta.bytebuf.mem= HeAp ");
    }

    @Test
    public void interfaceAndAbstractImplementationInitializeConcurrently() throws Exception {
        runProbe("abstract-concurrent");
    }

    @Test
    public void interfaceAndAllocatedImplementationInitializeConcurrently() throws Exception {
        runProbe("direct-concurrent");
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void eitherSequentialInitializationOrderRemainsValid() throws Exception {
        runProbe("interface-first");
        runProbe("direct-first");
    }

    private void runProbe(String probe, String... properties) throws Exception {
        Path log = this.output.resolve(probe + ".log");
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-ea");
        command.add("-Djava.system.class.loader=" + ColdLoader.class.getName());
        command.addAll(Arrays.asList(properties));
        command.addAll(List.of("-cp", testClasspath(), ByteBufInitializationTest.class.getName(), probe));

        Process child = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(child.waitFor(12, TimeUnit.SECONDS), () -> "cold JVM timed out for " + probe);
            assertEquals(0, child.exitValue(), Files.readString(log));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    private static String testClasspath() throws Exception {
        Set<String> entries = new LinkedHashSet<>();
        for (ClassLoader loader = ByteBufInitializationTest.class.getClassLoader(); loader != null; loader = loader.getParent()) {
            if (loader instanceof URLClassLoader urls) {
                for (URL url : urls.getURLs()) {
                    entries.add(Path.of(url.toURI()).toString());
                }
            }
        }
        entries.addAll(Arrays.asList(System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))));
        return String.join(File.pathSeparator, entries);
    }

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "pooled-direct" -> {
                assertEquals(Locale.forLanguageTag("tr-TR"), Locale.getDefault());
                assertSame(ByteBufUtils.POOLED_DIRECT_ALLOCATOR, ByteBufUtils.DEFAULT_ALLOCATOR);
            }
            case "unpooled-heap" -> {
                assertEquals(Locale.forLanguageTag("tr-TR"), Locale.getDefault());
                assertSame(ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR, ByteBufUtils.DEFAULT_ALLOCATOR);
            }
            case "abstract-concurrent" -> concurrentInitialization(AbstractStorageProbe::initialize);
            case "direct-concurrent" -> concurrentInitialization(ByteBufInitializationTest::initializeDirectStorage);
            case "interface-first" -> {
                assertEmpty();
                initializeDirectStorage();
            }
            case "direct-first" -> {
                initializeDirectStorage();
                assertEmpty();
            }
            default -> throw new AssertionError("unknown probe: " + args[0]);
        }
    }

    private static void concurrentInitialization(Runnable initialization) throws Exception {
        ColdLoader loader = (ColdLoader) ByteBufInitializationTest.class.getClassLoader();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread storage = initialize("cold-storage", initialization, failure);
        Thread contract = initialize("cold-contract", ByteBufInitializationTest::assertEmpty, failure);
        loader.coordinate(storage, contract);

        storage.start();
        try {
            assertTrue(loader.awaitStorage(), "implementation did not enter initialization: " + failure.get());
            contract.start();
            assertTrue(loader.awaitContract(), "interface did not enter initialization: " + failure.get());
        } finally {
            loader.resumeStorage();
        }

        storage.join(2000);
        contract.join(2000);
        assertNull(failure.get(), "class initialization failed");
        assertFalse(storage.isAlive(), "implementation remains blocked: " + Arrays.toString(storage.getStackTrace()));
        assertFalse(contract.isAlive(), "interface remains blocked: " + Arrays.toString(contract.getStackTrace()));
        assertEmpty();
    }

    private static Thread initialize(String name, Runnable initializer, AtomicReference<Throwable> failure) {
        Thread thread = new Thread(() -> {
            try {
                initializer.run();
            } catch (Throwable cause) {
                failure.compareAndSet(null, cause);
            }
        }, name);
        // A class initialization deadlock cannot be interrupted.
        thread.setDaemon(true);
        return thread;
    }

    private static void assertEmpty() {
        ByteBuf empty = ByteBuf.EMPTY;
        assertNotNull(empty);
        assertEquals(0, empty.capacity());
        assertEquals(1, empty.refCnt());
        assertFalse(empty.isLast());
        assertTrue(ByteBuf.LAST.isLast());
        assertSame(ByteBuf.LAST, ByteBuf.last(empty));
    }

    private static void initializeDirectStorage() {
        assertNotNull(AutoByteBuffer.RECYCLER);
    }

    private abstract static class AbstractStorageProbe extends AbstractByteBuf {
        private static void initialize() {
            // Invoking this method initializes AbstractByteBuf first.
        }
    }

    public static final class ColdLoader extends URLClassLoader {
        static {
            if (!registerAsParallelCapable()) {
                throw new ExceptionInInitializerError("parallel class loading unavailable");
            }
        }

        private final CountDownLatch storagePaused        = new CountDownLatch(1);
        private final CountDownLatch contractInitializing = new CountDownLatch(1);
        private final CountDownLatch resumeStorage        = new CountDownLatch(1);
        private       Thread         storageThread;
        private       Thread         contractThread;

        public ColdLoader(ClassLoader parent) throws Exception {
            super(classpathUrls(), parent);
        }

        private static URL[] classpathUrls() throws Exception {
            List<URL> urls = new ArrayList<>();
            for (String entry : System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))) {
                urls.add(Path.of(entry).toUri().toURL());
            }
            return urls.toArray(new URL[0]);
        }

        public void coordinate(Thread storage, Thread contract) {
            this.storageThread = storage;
            this.contractThread = contract;
        }

        public boolean awaitStorage() throws InterruptedException {
            return this.storagePaused.await(5, TimeUnit.SECONDS);
        }

        public boolean awaitContract() throws InterruptedException {
            return this.contractInitializing.await(5, TimeUnit.SECONDS);
        }

        public void resumeStorage() {
            this.resumeStorage.countDown();
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (this.storageThread != null) {
                if (Thread.currentThread() == this.storageThread && this.storagePaused.getCount() != 0 && initializing("AbstractReferenceHolder")) {
                    this.storagePaused.countDown();
                    try {
                        if (!this.resumeStorage.await(5, TimeUnit.SECONDS)) {
                            throw new ClassNotFoundException("initialization gate timed out");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new ClassNotFoundException("initialization gate interrupted", e);
                    }
                }
                if (Thread.currentThread() == this.contractThread && initializing("ByteBuf")) {
                    this.contractInitializing.countDown();
                }
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> type = findLoadedClass(name);
                if (type == null) {
                    boolean local = name.startsWith(PACKAGE) && !StringUtils.equals(name, ColdLoader.class.getName());
                    type = local ? findClass(name) : super.loadClass(name, false);
                }
                if (resolve) {
                    resolveClass(type);
                }
                return type;
            }
        }

        private static boolean initializing(String name) {
            return Arrays.stream(Thread.currentThread().getStackTrace()).anyMatch(frame -> StringUtils.equals(frame.getClassName(), PACKAGE + name) && StringUtils.equals(frame.getMethodName(), "<clinit>"));
        }
    }
}
