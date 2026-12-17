/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.neta.example.ssladvanced.tlsversion.udp;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.security.Provider;
import java.security.Security;

/** 仅这组示例加载 wolfJSSE，其他示例无需安装它。 */
final class WolfJsse {
    private WolfJsse() {
    }

    static void register() throws Exception {
        Class<? extends Provider> provider;
        try {
            provider = Class.forName("com.wolfssl.provider.jsse.WolfSSLProvider").asSubclass(Provider.class);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("请将 wolfjsse.jar 和 lib/ 放在 build/wolfjsse/ 或 wolfJsseDir 指定的目录下。", e);
        }

        // 先加载 wolfSSL，再加载依赖它的 JNI 库。
        loadLibrary("wolfssl");
        loadLibrary("wolfssljni");
        System.setProperty("wolfssl.skipLibraryLoad", "true");
        Security.addProvider(provider.getConstructor().newInstance());
    }

    private static void loadLibrary(String name) throws Exception {
        var resource = WolfJsse.class.getResource("/" + System.mapLibraryName(name));
        if (resource == null) {
            System.loadLibrary(name);
        } else {
            System.load(Path.of(resource.toURI()).toString());
        }
    }
}
