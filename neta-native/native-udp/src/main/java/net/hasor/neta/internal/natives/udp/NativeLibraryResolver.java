/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.udp;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import net.hasor.cobble.StringUtils;

/** Resolves packaged native libraries for the current JVM. The caller loads the resulting path. */
final class NativeLibraryResolver {
    private NativeLibraryResolver() {
    }

    static Path resolve(Class<?> owner, String library, String propertyPrefix) throws IOException {
        String explicit = System.getProperty(propertyPrefix + ".library");
        if (StringUtils.isNotEmpty(explicit)) {
            return Path.of(explicit).toAbsolutePath();
        }

        String target = platform(propertyPrefix);
        String file = System.mapLibraryName(library);
        try (var input = owner.getResourceAsStream(target + "/" + file)) {
            if (input == null) {
                throw new IOException("No " + library + " library packaged for " + target);
            }

            Path directory = Files.createTempDirectory(library + "-");
            Path extracted = directory.resolve(file);
            directory.toFile().deleteOnExit();
            extracted.toFile().deleteOnExit();
            Files.copy(input, extracted);
            return extracted;
        }
    }

    static String platform(String propertyPrefix) {
        String os = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        String cpu = System.getProperty("os.arch").toLowerCase(Locale.ROOT);
        String platform = os;
        if (os.startsWith("windows")) {
            platform = "windows";
        } else if (os.startsWith("mac") || os.startsWith("darwin")) {
            platform = "macos";
        } else if (os.startsWith("ohos") || os.startsWith("harmony")) {
            platform = "ohos";
        }

        String architecture = switch (cpu) {
            case "amd64", "x86_64" -> "x86_64";
            case "aarch64", "arm64" -> "arm64";
            default -> cpu;
        };

        String abi = System.getProperty(propertyPrefix + ".abi");
        if (abi == null) {
            abi = StringUtils.equals("linux", platform) ? linuxAbi() : "";
        }

        return platform + "-" + architecture + (abi.isEmpty() ? "" : "-" + abi);
    }

    private static String linuxAbi() {
        try (var mappings = Files.lines(Path.of("/proc/self/maps"))) {
            return mappings.anyMatch(line -> line.contains("/ld-musl-")) ? "musl" : "gnu";
        } catch (IOException unreadable) {
            return "gnu";
        }
    }
}
