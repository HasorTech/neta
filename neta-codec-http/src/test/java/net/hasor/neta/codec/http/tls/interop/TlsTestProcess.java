/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.tls.interop;
import java.io.File;
import java.io.PrintWriter;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Security;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import net.hasor.cobble.StringUtils;
import org.junit.platform.launcher.TagFilter;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectPackage;

final class TlsTestProcess {
    private TlsTestProcess() {
    }

    static void withoutIcu(Path directory, Class<?> caller) throws Exception {
        run(directory, "without-icu", caller.getPackageName());
    }

    static void legacyTls(Path directory, Class<?> cases) throws Exception {
        run(directory, "legacy-tls", cases.getName());
    }

    private static void run(Path directory, String profile, String target) throws Exception {
        Path log = directory.resolve(profile + ".log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        boolean withoutIcu = StringUtils.equals("without-icu", profile);
        String leakDetection = System.getProperty("neta.bytebuf.leakDetection", "simple");
        Process child = new ProcessBuilder(java, "-Dneta.bytebuf.leakDetection=" + leakDetection, "-Dneta.test.withoutIcu=" + withoutIcu, "-cp", classpath(withoutIcu), TlsTestProcess.class.getName(), profile, target).redirectErrorStream(true).redirectOutput(log.toFile()).start();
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
        LauncherDiscoveryRequestBuilder tests = LauncherDiscoveryRequestBuilder.request();
        switch (args[0]) {
            case "without-icu" -> tests.selectors(selectPackage(args[1])).filters(TagFilter.includeTags("tls-without-icu"));
            case "legacy-tls" -> {
                // 子 JVM 在初始化 JSSE 前放开测试需要的协议版本。
                Set<String> legacyProtocols = Set.of("TLSv1", "TLSv1.1");
                String disabledAlgorithms = Security.getProperty("jdk.tls.disabledAlgorithms");
                Security.setProperty("jdk.tls.disabledAlgorithms", Arrays.stream(disabledAlgorithms.split(",")).map(String::strip).filter(algorithm -> !legacyProtocols.contains(algorithm)).collect(Collectors.joining(", ")));
                tests.selectors(selectClass(args[1]));
            }
            default -> throw new IllegalArgumentException("Unknown TLS test profile: " + args[0]);
        }

        SummaryGeneratingListener listener = new SummaryGeneratingListener();
        try (var session = LauncherFactory.openSession()) {
            session.getLauncher().execute(tests.build(), listener);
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
