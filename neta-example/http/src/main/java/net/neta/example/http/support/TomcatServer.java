/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 */
package net.neta.example.http.support;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import net.hasor.cobble.io.FileUtils;
import net.hasor.neta.codec.ssl.SslUtils;
import org.apache.catalina.connector.Connector;
import org.apache.catalina.startup.Tomcat;
import org.apache.coyote.http2.Http2Protocol;
import org.apache.tomcat.util.net.SSLHostConfig;
import org.apache.tomcat.util.net.SSLHostConfigCertificate;

/** 内嵌 Tomcat 对端，在回环临时端口提供示例所需的响应。 */
public final class TomcatServer implements AutoCloseable {
    private final Tomcat  tomcat;
    private final Path    base;
    private       boolean closed;

    private TomcatServer() throws IOException {
        this.tomcat = new Tomcat();
        this.base = Files.createTempDirectory("neta-tomcat-");
    }

    public static TomcatServer startHttp1(boolean tls) throws Exception {
        return start(false, tls, "/hello", hello());
    }

    /** 明文连接同时支持 HTTP/1.1 Upgrade 和直接使用 HTTP/2。 */
    public static TomcatServer startHttp2(boolean tls) throws Exception {
        return start(true, tls, "/hello", hello());
    }

    /** 只提供下载示例使用的 HTTP/1.1 附件。 */
    public static TomcatServer startDownload() throws Exception {
        return start(false, false, "/download", new HttpServlet() {
            @Override
            protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
                try (var file = TomcatServer.class.getResourceAsStream("/download/hello.txt")) {
                    response.setContentType("application/octet-stream");
                    response.setHeader("Content-Disposition", "attachment; filename=hello.txt");
                    file.transferTo(response.getOutputStream());
                }
            }
        });
    }

    public InetSocketAddress getAddress() {
        return new InetSocketAddress("127.0.0.1", this.tomcat.getConnector().getLocalPort());
    }

    @Override
    public void close() throws Exception {
        if (this.closed) {
            return;
        }
        this.closed = true;

        try (AutoCloseable deleteBase = () -> FileUtils.deleteDirectory(this.base.toFile()); AutoCloseable destroy = this.tomcat::destroy) {
            if (this.tomcat.getServer().getState().isAvailable()) {
                this.tomcat.stop();
            }
        }
    }

    private static TomcatServer start(boolean http2, boolean tls, String path, HttpServlet servlet) throws Exception {
        var peer = new TomcatServer();
        try {
            peer.configure(http2, tls);
            var context = peer.tomcat.addContext("", peer.base.toString());
            Tomcat.addServlet(context, "example", servlet);
            context.addServletMappingDecoded(path, "example");
            peer.tomcat.start();
            return peer;
        } catch (Exception | Error failure) {
            try {
                peer.close();
            } catch (Exception | Error cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private void configure(boolean http2, boolean tls) throws Exception {
        this.tomcat.setBaseDir(this.base.toString());
        var connector = this.tomcat.getConnector();
        connector.setPort(0);
        connector.setProperty("address", "127.0.0.1");
        if (http2) {
            connector.addUpgradeProtocol(new Http2Protocol());
        }

        if (tls) {
            configureTls(connector);
        }
    }

    private static HttpServlet hello() {
        return new HttpServlet() {
            @Override
            protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
                System.out.println("Tomcat received " + request.getProtocol() + " " + request.getRequestURI());
                response.setContentType("text/plain; charset=utf-8");
                response.getWriter().write("hello");
            }
        };
    }

    private static void configureTls(Connector connector) throws Exception {
        char[] password = "demo-key".toCharArray();
        var keys = KeyStore.getInstance(KeyStore.getDefaultType());
        keys.load(null, null);
        try (var certificate = TomcatServer.class.getResourceAsStream("/ssl/server.crt"); var key = TomcatServer.class.getResourceAsStream("/ssl/server.pem")) {
            keys.setKeyEntry("localhost", SslUtils.toPrivateKey(key, null), password, SslUtils.toX509Certificates(certificate));
        }

        connector.setScheme("https");
        connector.setSecure(true);
        connector.setProperty("SSLEnabled", "true");
        var host = new SSLHostConfig();
        var certificate = new SSLHostConfigCertificate(host, SSLHostConfigCertificate.Type.RSA);
        certificate.setCertificateKeystore(keys);
        certificate.setCertificateKeystorePassword(new String(password));
        host.addCertificate(certificate);
        connector.addSslHostConfig(host);
    }
}
