/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.io.File;
import java.io.PrintWriter;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.platform.launcher.TagFilter;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectPackage;

final class TlsTestProcess {
    private TlsTestProcess() {
    }

    static void withoutIcu(Path directory, Class<?> caller) throws Exception {
        run(directory, null, caller.getPackageName());
    }

    static void legacyTls(Path directory, Class<?> caller) throws Exception {
        URL security = TlsTestProcess.class.getResource("/ssl/legacy-protocols.security");
        assertNotNull(security);
        run(directory, security, caller.getPackageName());
    }

    private static void run(Path directory, URL legacySecurity, String testPackage) throws Exception {
        boolean withoutIcu = legacySecurity == null;
        String profile = withoutIcu ? "without-icu" : "legacy-tls";
        Path log = directory.resolve(profile + ".log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String leakDetection = System.getProperty("neta.bytebuf.leakDetection", "simple");
        String profileOption = withoutIcu ? "-Dneta.test.withoutIcu=true" : "-Djava.security.properties=" + legacySecurity.toURI();
        Process child = new ProcessBuilder(java, "-ea", "-Dneta.bytebuf.leakDetection=" + leakDetection,
                profileOption, "-cp", classpath(withoutIcu), TlsTestProcess.class.getName(), profile, testPackage)
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        try {
            boolean exited = child.waitFor(65, TimeUnit.SECONDS);
            String output = Files.readString(log);
            assertTrue(exited, profile + " test process timed out: " + output);
            assertEquals(0, child.exitValue(), output);
            System.out.print(output);
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    public static void main(String[] args) {
        String tag = switch (args[0]) {
            case "without-icu" -> "tls-without-icu";
            case "legacy-tls" -> {
                System.setProperty("neta.test.legacyTls", "true");
                yield "legacy-tls";
            }
            default -> throw new IllegalArgumentException("Unknown TLS test profile: " + args[0]);
        };
        var tests = LauncherDiscoveryRequestBuilder.request()
                .selectors(selectPackage(args[1]))
                .filters(TagFilter.includeTags(tag))
                .build();

        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        try (var session = LauncherFactory.openSession()) {
            session.getLauncher().execute(tests, listener);
        }
        var summary = listener.getSummary();
        PrintWriter output = new PrintWriter(System.out, true);
        summary.printTo(output);
        summary.printFailuresTo(output);
        if (summary.getTestsFoundCount() == 0 || summary.getTestsSucceededCount() != summary.getTestsFoundCount()) {
            System.exit(1);
        }
    }

    private static String classpath(boolean withoutIcu) throws Exception {
        // Gradle worker 的测试依赖在测试类加载器中。IDE 也可能直接使用 java.class.path。
        Set<Path> entries = new LinkedHashSet<>();
        for (ClassLoader loader = TlsTestProcess.class.getClassLoader(); loader != null; loader = loader.getParent()) {
            if (loader instanceof URLClassLoader urls) {
                for (URL url : urls.getURLs()) {
                    entries.add(Path.of(url.toURI()));
                }
            }
        }
        for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
            entries.add(Path.of(entry));
        }
        return entries.stream().filter(path -> !withoutIcu || !path.getFileName().toString().startsWith("icu4j-")).map(Path::toString).collect(Collectors.joining(File.pathSeparator));
    }
}
