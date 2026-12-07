/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import tech.kwik.agent15.engine.ServerMessageSender;
import tech.kwik.agent15.handshake.*;

/** Lets a test replace a selected outgoing TLS message while delegating the remainder to Kwik. */
public class KwikServerMessages implements ServerMessageSender {
    private final ServerMessageSender sender;

    public KwikServerMessages(ServerMessageSender sender) {
        this.sender = sender;
    }

    @Override
    public void send(ServerHello message) throws IOException {
        this.sender.send(message);
    }

    @Override
    public void send(HelloRetryRequest message) throws IOException {
        this.sender.send(message);
    }

    @Override
    public void send(EncryptedExtensions message) throws IOException {
        this.sender.send(message);
    }

    @Override
    public void send(CertificateMessage message) throws IOException {
        this.sender.send(message);
    }

    @Override
    public void send(CertificateVerifyMessage message) throws IOException {
        this.sender.send(message);
    }

    @Override
    public void send(FinishedMessage message) throws IOException {
        this.sender.send(message);
    }

    @Override
    public void send(NewSessionTicketMessage message) throws IOException {
        this.sender.send(message);
    }
}
