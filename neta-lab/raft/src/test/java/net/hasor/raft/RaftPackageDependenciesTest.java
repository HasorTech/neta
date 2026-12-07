/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.spi.ToolProvider;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RaftPackageDependenciesTest {
    private static final String                   API                     = "net.hasor.raft";
    private static final Pattern                  EDGE                    = Pattern.compile("^\\s*(\\S+)\\s+->\\s+(\\S+).*$");
    private static final Map<String, Set<String>> ALLOWED                 = Map.ofEntries(Map.entry("api", Set.of("model", "node", "node.consensus")), Map.entry("node", Set.of("model", "storage", "transport", "transport.model")), Map.entry("node.consensus", Set.of("model", "node", "storage", "transport.model")), Map.entry("transport", Set.of("model", "transport.model")), Map.entry("transport.model", Set.of()), Map.entry("storage", Set.of("model")), Map.entry("model", Set.of()));
    private static final Set<String>              CONSENSUS_STORAGE_TYPES = Set.of(API + ".storage.RaftLog", API + ".storage.RaftLogEntryRecord", API + ".storage.RaftSnapshotRecord");
    private static final Map<String, Set<String>> COBBLE_CALLBACKS        = Map.of("net.hasor.cobble.function.Callable", Set.of("node", "node.consensus"), "net.hasor.cobble.function.EConsumer", Set.of("api", "node", "node.consensus"), "net.hasor.cobble.function.EFunction", Set.of("node", "node.consensus"), "net.hasor.cobble.function.ESupplier", Set.of("api", "node"));

    @Test
    void compiledPackagesOnlyDependOnTheirLowerLevelCollaborators() throws Exception {
        Path classes = classDirectory(RaftNode.class);
        StringWriter output = new StringWriter();
        PrintWriter writer = new PrintWriter(output);
        ToolProvider jdeps = ToolProvider.findFirst("jdeps").orElseThrow();
        int status = jdeps.run(writer, writer, "--ignore-missing-deps", "-verbose:class", "-filter:none", classes.toString());
        writer.flush();
        assertEquals(0, status, output::toString);

        Set<String> observed = new HashSet<>();
        for (String line : output.toString().lines().toList()) {
            var edge = EDGE.matcher(line);
            if (!edge.matches() || !inModule(packageName(edge.group(1)))) {
                continue;
            }
            String from = role(packageName(edge.group(1)));
            observed.add(from);
            String targetClass = edge.group(2);
            String targetPackage = packageName(targetClass);
            if (inModule(targetPackage)) {
                String to = role(targetPackage);
                assertTrue(from.equals(to) || ALLOWED.getOrDefault(from, Set.of()).contains(to), line);
                if (from.equals("node.consensus") && to.equals("storage")) {
                    assertTrue(CONSENSUS_STORAGE_TYPES.contains(targetClass), line);
                }
            } else if (COBBLE_CALLBACKS.containsKey(targetClass)) {
                assertTrue(COBBLE_CALLBACKS.get(targetClass).contains(from), line);
            } else if (targetPackage.equals("net.hasor.cobble.concurrent.future")) {
                assertTrue(Set.of("api", "node", "node.consensus", "transport").contains(from), line);
            } else if (targetClass.equals("net.hasor.cobble.StringUtils")) {
                assertEquals("node", from, line);
            } else if (targetClass.equals("net.hasor.cobble.logging.Logger")) {
                assertTrue(Set.of("node", "storage", "transport").contains(from), line);
            } else if (targetPackage.startsWith("net.hasor.")) {
                if (from.equals("storage")) {
                    assertEquals("net.hasor.neta.bytebuf", targetPackage, line);
                } else {
                    assertEquals("transport", from, line);
                }
            }
        }
        assertEquals(ALLOWED.keySet(), observed);
    }

    @Test
    void rootPackageContainsApplicationEntryPoints() throws Exception {
        Path root = classDirectory(RaftNode.class).resolve(API.replace('.', '/'));
        try (var files = Files.list(root)) {
            Set<String> classes = new HashSet<>();
            files.map(path -> path.getFileName().toString()).filter(name -> name.endsWith(".class")).forEach(classes::add);
            assertEquals(Set.of("RaftNode.class", "RaftConfig.class", "RaftCommandHandler.class", "RaftNotLeaderException.class", "RaftWatchListener.class"), classes);
        }
    }

    @Test
    void raftTypesAreTopLevelInMainAndTestOutputs() throws Exception {
        assertTopLevelClasses(RaftNode.class);
        assertTopLevelClasses(RaftPackageDependenciesTest.class);
    }

    private static void assertTopLevelClasses(Class<?> entryPoint) throws Exception {
        try (var paths = Files.walk(classDirectory(entryPoint).resolve(API.replace('.', '/')))) {
            List<Path> nestedClasses = paths.filter(path -> {
                String name = path.getFileName().toString();
                return name.endsWith(".class") && name.contains("$");
            }).toList();
            assertEquals(List.of(), nestedClasses);
        }
    }

    private static Path classDirectory(Class<?> entryPoint) throws Exception {
        return Path.of(entryPoint.getProtectionDomain().getCodeSource().getLocation().toURI());
    }

    private static String packageName(String className) {
        int separator = className.lastIndexOf('.');
        return separator < 0 ? "" : className.substring(0, separator);
    }

    private static boolean inModule(String name) {
        return name.equals(API) || name.startsWith(API + ".");
    }

    private static String role(String name) {
        if (name.equals(API)) {
            return "api";
        }
        return name.substring(API.length() + 1);
    }
}
