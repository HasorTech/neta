/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.process;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

/** Resolves the library relative to this module, also when shaded into Neta. */
final class NativeLibraryResolver {
    void load() {
        try {
            System.load(this.resolve().toString());
        } catch (IOException failure) {
            throw new ExceptionInInitializerError(failure);
        }
    }

    Path resolve() throws IOException {
        String explicit = System.getProperty("neta.process.library");
        if (explicit != null && !explicit.isEmpty()) {
            return Path.of(explicit).toAbsolutePath();
        }
        String file = System.mapLibraryName("neta_process");
        String resource = this.platform() + "/" + file;
        try (var input = this.getClass().getResourceAsStream(resource)) {
            if (input == null) {
                throw new IOException("No native library packaged for " + resource);
            }
            Path directory = Files.createTempDirectory("neta-process-");
            Path extracted = directory.resolve(file);
            directory.toFile().deleteOnExit();
            extracted.toFile().deleteOnExit();
            Files.copy(input, extracted);
            return extracted;
        }
    }

    String platform() {
        String os = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        String cpu = System.getProperty("os.arch").toLowerCase(Locale.ROOT);
        String arch = switch (cpu) {
            case "amd64", "x86_64" -> "x86_64";
            case "aarch64", "arm64" -> "arm64";
            default -> cpu;
        };
        if (os.startsWith("linux")) {
            String abi = System.getProperty("neta.process.abi");
            return "linux-" + arch + "-" + (abi == null ? this.linuxAbi() : abi);
        }
        if (os.startsWith("windows")) {
            return "windows-" + arch;
        }
        if (os.startsWith("mac") || os.startsWith("darwin")) {
            return "macos-" + arch;
        }
        if (os.startsWith("ohos") || os.startsWith("harmony")) {
            return "ohos-" + arch;
        }
        return os + "-" + arch;
    }

    private String linuxAbi() {
        try (var mappings = Files.lines(Path.of("/proc/self/maps"))) {
            return mappings.anyMatch(line -> line.contains("/ld-musl-")) ? "musl" : "gnu";
        } catch (IOException unreadable) {
            return "gnu";
        }
    }
}
