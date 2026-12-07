/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.util.Arrays;
import java.util.List;
import tech.kwik.core.packet.QuicPacket;

public class KwikDeferredDatagramSocket extends DatagramSocket {
    private volatile boolean                     defer;
    private final    ThreadLocal<DatagramPacket> held = new ThreadLocal<>();
    private          KwikApplicationReceiveGate  receiveGate;

    public KwikDeferredDatagramSocket(boolean defer) throws IOException {
        this("127.0.0.1", defer);
    }

    KwikDeferredDatagramSocket(String host, boolean defer) throws IOException {
        this(new InetSocketAddress(host, 0), defer);
    }

    protected KwikDeferredDatagramSocket(InetSocketAddress bindAddress, boolean defer) throws SocketException {
        super(bindAddress);
        this.defer = defer;
    }

    public boolean isDeferred() {
        return defer;
    }

    public void setDeferred(boolean defer) {
        this.defer = defer;
    }

    public void configureReceiveGate(KwikApplicationReceiveGate gate) {
        this.receiveGate = gate;
    }

    @Override
    public void receive(DatagramPacket datagram) throws IOException {
        int capacity = datagram.getLength();
        super.receive(datagram);
        while (this.receiveGate != null && this.receiveGate.shouldDiscard(datagram)) {
            datagram.setLength(capacity);
            super.receive(datagram);
        }
    }

    @Override
    public void send(DatagramPacket datagram) throws IOException {
        if (!shouldDefer(datagram)) {
            super.send(datagram);
            return;
        }
        if (held.get() != null) {
            throw new IOException("Kwik did not report the preceding sent datagram");
        }
        int start = datagram.getOffset();
        var bytes = Arrays.copyOfRange(datagram.getData(), start, start + datagram.getLength());
        held.set(new DatagramPacket(bytes, bytes.length, datagram.getSocketAddress()));
    }

    protected boolean shouldDefer(DatagramPacket datagram) {
        return defer;
    }

    public DatagramPacket take() {
        var datagram = held.get();
        held.remove();
        return datagram;
    }

    public void forward(DatagramPacket datagram, List<QuicPacket> packets) throws IOException {
        forward(datagram);
    }

    public void forward(DatagramPacket datagram) throws IOException {
        if (datagram != null) {
            super.send(datagram);
        }
    }
}
