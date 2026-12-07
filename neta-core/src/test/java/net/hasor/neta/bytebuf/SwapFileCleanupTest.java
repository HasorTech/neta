/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.io.File;
import java.io.RandomAccessFile;
import java.lang.ref.WeakReference;
import java.nio.file.*;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import net.hasor.cobble.SystemUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 25000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class SwapFileCleanupTest {
    private enum Scenario {
        RELEASE,
        CONSUME,
        FAILED_CREATION,
        FAILED_DELETION,
        EXIT
    }

    @Test
    public void releaseUnregistersOnlyItsOwnedFile(@TempDir Path directory) throws Exception {
        runBoth(directory, Scenario.RELEASE);
    }

    @Test
    public void consumingSegmentsUnregistersRetiredPrefixes(@TempDir Path directory) throws Exception {
        runBoth(directory, Scenario.CONSUME);
    }

    @Test
    public void creationFailureRemovesItsFileAndCallback(@TempDir Path directory) throws Exception {
        runExitProbe(directory, Scenario.FAILED_CREATION, true);
    }

    @Test
    public void failedDeletionKeepsOnlyThePathForExitRetry(@TempDir Path directory) throws Exception {
        runExitProbe(directory, Scenario.FAILED_DELETION, false);
    }

    @Test
    public void normalJvmExitRetainsTheDeletionFallback(@TempDir Path directory) throws Exception {
        runBoth(directory, Scenario.EXIT);
    }

    private static void runBoth(Path directory, Scenario scenario) throws Exception {
        runExitProbe(Files.createDirectory(directory.resolve("file")), scenario, false);
        runExitProbe(Files.createDirectory(directory.resolve("mapped")), scenario, true);
    }

    private static void runExitProbe(Path directory, Scenario scenario, boolean direct) throws Exception {
        Path log = directory.resolve("child.log");
        String classpath = Stream.of(SwapFileCleanupTest.class, ByteBuf.class, SystemUtils.class).map(type -> {
            try {
                return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
            } catch (Exception failure) {
                throw new AssertionError(failure);
            }
        }).distinct().collect(Collectors.joining(File.pathSeparator));
        Process child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-ea", "-Djava.io.tmpdir=" + directory, "-cp", classpath, ExitProcess.class.getName(), directory.toString(), scenario.name(), Boolean.toString(direct)).redirectErrorStream(true).redirectOutput(log.toFile()).start();

        try {
            assertTrue(child.waitFor(10, TimeUnit.SECONDS), "swap cleanup child did not exit");
            assertEquals(0, child.exitValue(), Files.readString(log));
            for (String name : Files.readAllLines(directory.resolve("keep"))) {
                Path replacement = directory.resolve(name);
                assertTrue(Files.isRegularFile(replacement), "stale shutdown callback deleted the replacement " + name);
                assertEquals("replacement", Files.readString(replacement));
            }
            for (String name : Files.readAllLines(directory.resolve("remove"))) {
                assertFalse(Files.exists(directory.resolve(name)), "exit callback left the registered path " + name);
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(3, TimeUnit.SECONDS);
            }
        }
    }

    public static class ExitProcess {
        private static final String PREFIX = "neta-swap-cleanup-";

        public static void main(String[] args) throws Exception {
            Path directory = Path.of(args[0]);
            boolean direct = Boolean.parseBoolean(args[2]);
            switch (Scenario.valueOf(args[1])) {
                case RELEASE -> awaitCollected(releaseOne(directory, direct));
                case CONSUME -> awaitCollected(consumePrefix(directory, direct));
                case FAILED_CREATION -> verifyFailedCreation(directory);
                case FAILED_DELETION -> awaitCollected(blockDeletion(directory));
                case EXIT -> awaitCollected(leaveForExit(directory, direct));
            }
        }

        private static WeakReference<ByteBuf> releaseOne(Path directory, boolean direct) throws Exception {
            ByteBuf retired = swap(direct, 8);
            ByteBuf live = swap(direct, 8);
            Path retiredPath = path(retired);
            Path livePath = path(live);
            retired.release();
            try {
                retired.release();
                throw new AssertionError("second release unexpectedly succeeded");
            } catch (IllegalStateException expected) {
                assert retired.isFree();
            }

            assert Files.notExists(retiredPath) : retiredPath;
            assert Files.isRegularFile(livePath) : livePath;
            replaceRetiredFile(retiredPath);
            expectations(directory, List.of(retiredPath), List.of(livePath));
            return new WeakReference<>(live);
        }

        private static WeakReference<ByteBuf> consumePrefix(Path directory, boolean direct) throws Exception {
            ByteBuf buffer = swap(direct, 48);
            List<Path> segments;
            try (Stream<Path> files = Files.list(directory)) {
                segments = files.filter(file -> file.getFileName().toString().startsWith(PREFIX)).toList();
            }
            assert segments.size() == 3 : segments;
            Path head = path(buffer);
            buffer.skipReadableBytes(16);
            buffer.markReader();

            assert buffer.readableBytes() == 32;
            assert Files.notExists(head) : head;
            List<Path> suffix = segments.stream().filter(file -> !file.equals(head)).toList();
            assert suffix.stream().allMatch(Files::isRegularFile);
            replaceRetiredFile(head);
            expectations(directory, List.of(head), suffix);
            return new WeakReference<>(buffer);
        }

        private static void verifyFailedCreation(Path directory) throws Exception {
            try (WatchService watch = directory.getFileSystem().newWatchService()) {
                directory.register(watch, StandardWatchEventKinds.ENTRY_CREATE);
                ByteBuf buffer = ByteBufAllocator.DEFAULT.swapFileDirect(1, -1, PREFIX);
                try {
                    buffer.writeBytes(new byte[8]);
                    throw new AssertionError("mapping with a negative size unexpectedly succeeded");
                } catch (RuntimeException expected) {
                    // Check the actual path created before the mapping failed.
                } finally {
                    buffer.release();
                }
                WatchKey key = watch.poll(3, TimeUnit.SECONDS);
                assert key != null : "creation event missing";
                List<Path> created = key.pollEvents().stream().filter(event -> event.kind() == StandardWatchEventKinds.ENTRY_CREATE).map(event -> directory.resolve((Path) event.context())).toList();
                assert created.size() == 1 : created;
                Path retired = created.get(0);
                assert Files.notExists(retired) : retired;
                replaceRetiredFile(retired);
                expectations(directory, created, List.of());
            }
        }

        private static WeakReference<ByteBuf> blockDeletion(Path directory) throws Exception {
            ByteBuf buffer = swap(false, 8);
            Path path = path(buffer);
            // An open handle can block deletion. Where unlink is permitted, a nonempty directory does.
            try (RandomAccessFile hold = new RandomAccessFile(path.toFile(), "r")) {
                Path child = null;
                if (path.toFile().delete()) {
                    Files.createDirectory(path);
                    child = Files.createFile(path.resolve("prevent-deletion"));
                }
                buffer.release();
                assert Files.exists(path) : "release did not encounter the intended deletion failure";
                if (child != null) {
                    Files.delete(child);
                }
            }
            expectations(directory, List.of(), List.of(path));
            return new WeakReference<>(buffer);
        }

        private static WeakReference<ByteBuf> leaveForExit(Path directory, boolean direct) throws Exception {
            ByteBuf buffer = swap(direct, 8);
            expectations(directory, List.of(), List.of(path(buffer)));
            return new WeakReference<>(buffer);
        }

        private static void awaitCollected(WeakReference<ByteBuf> buffer) throws Exception {
            // Ensure the callback does not keep the buffer alive and let the JVM close unreachable file handles.
            for (int attempt = 0; attempt < 30 && !buffer.refersTo(null); attempt++) {
                System.gc();
                Thread.sleep(50);
            }
            assert buffer.refersTo(null) : "exit cleanup still retains the swap buffer";
        }

        private static ByteBuf swap(boolean direct, int bytes) {
            ByteBuf buffer = direct ? ByteBufAllocator.DEFAULT.swapFileDirect(1, 16, PREFIX) : ByteBufAllocator.DEFAULT.swapFile(1, 16, PREFIX);
            buffer.writeBytes(new byte[bytes]);
            buffer.markWriter();
            return buffer;
        }

        private static Path path(ByteBuf buffer) {
            return ((SwapFileByteBuf) buffer).getTempFile().toPath();
        }

        private static void replaceRetiredFile(Path path) throws Exception {
            Files.writeString(path, "replacement", StandardOpenOption.CREATE_NEW);
        }

        private static void expectations(Path directory, List<Path> keep, List<Path> remove) throws Exception {
            Files.write(directory.resolve("keep"), keep.stream().map(path -> path.getFileName().toString()).toList());
            Files.write(directory.resolve("remove"), remove.stream().map(path -> path.getFileName().toString()).toList());
        }
    }
}
