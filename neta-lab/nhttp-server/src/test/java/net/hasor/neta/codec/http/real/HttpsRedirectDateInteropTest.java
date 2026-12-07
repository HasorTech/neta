/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletTestTransport;
import net.hasor.nhttp.server.connector.ResponseDateObservation;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.http.HttpVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class HttpsRedirectDateInteropTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void plaintextHttp10RedirectHasDate() throws Exception {
        redirect(HttpVersion.HTTP_1_0);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void plaintextHttp11RedirectHasDate() throws Exception {
        redirect(HttpVersion.HTTP_1_1);
    }

    private void redirect(HttpVersion version) throws Exception {
        ServletInteropTls tls = ServletInteropTls.create();
        SslConfig ssl = new SslConfig();
        ssl.setSslContext(tls.server);
        NetaHttpServer server = new NetaHttpServer().http2(true).ssl(ssl);
        HttpClient client = new HttpClient();
        client.setFollowRedirects(false);
        try {
            NetListen listener = ServletTestTransport.start(server, true);
            client.start();

            ResponseDateObservation dateObservation = new ResponseDateObservation();
            ContentResponse response = client.newRequest("http://localhost:" + listener.getListenPort() + "/redirect?q=1").version(version).timeout(5, TimeUnit.SECONDS).send();

            assertEquals(301, response.getStatus());
            assertEquals(version, response.getVersion());
            assertEquals("https://localhost:" + listener.getListenPort() + "/redirect?q=1", response.getHeaders().get("Location"));
            dateObservation.assertCurrentDate(response.getHeaders().getValuesList("Date"));
        } finally {
            try {
                client.stop();
            } finally {
                server.stop();
            }
        }
    }
}
