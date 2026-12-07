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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IntSummaryStatistics;
import java.util.List;

public class KwikFeedbackSocket extends DatagramSocket {
    private final    List<DatagramPacket>       pending        = new ArrayList<>();
    private final    int                        capacity;
    private volatile boolean                    hold;
    private volatile boolean                    measureLargeDatagrams;
    private final    KwikApplicationReceiveGate receiveGate;
    private final    IntSummaryStatistics       largeDatagrams = new IntSummaryStatistics();

    public KwikFeedbackSocket() throws SocketException {
        this(null);
    }

    public KwikFeedbackSocket(KwikApplicationReceiveGate receiveGate) throws SocketException {
        this(128, receiveGate);
    }

    protected KwikFeedbackSocket(int capacity, KwikApplicationReceiveGate receiveGate) throws SocketException {
        super(new InetSocketAddress("127.0.0.1", 0));
        this.capacity = capacity;
        this.receiveGate = receiveGate;
    }

    public void holdFeedback(boolean hold) {
        this.hold = hold;
    }

    public boolean isHoldingFeedback() {
        return this.hold;
    }

    public void measureLargeDatagrams() {
        this.measureLargeDatagrams = true;
    }

    public IntSummaryStatistics largeDatagramSizes() {
        synchronized (this.largeDatagrams) {
            return new IntSummaryStatistics(this.largeDatagrams.getCount(), this.largeDatagrams.getMin(), this.largeDatagrams.getMax(), this.largeDatagrams.getSum());
        }
    }

    @Override
    public void receive(DatagramPacket packet) throws IOException {
        int capacity = packet.getLength();
        while (true) {
            super.receive(packet);
            if (measureLargeDatagrams && packet.getLength() >= 1000 && (packet.getData()[packet.getOffset()] & 0x80) == 0) {
                synchronized (largeDatagrams) {
                    largeDatagrams.accept(packet.getLength());
                }
            }
            beforeDelivery(packet);
            var gate = this.receiveGate;
            if (gate == null || !gate.shouldDiscard(packet)) {
                return;
            }
            packet.setLength(capacity);
        }
    }

    protected void beforeDelivery(DatagramPacket packet) {
    }

    @Override
    public synchronized void send(DatagramPacket packet) throws IOException {
        if (hold && (packet.getData()[packet.getOffset()] & 0x80) == 0) {
            if (pending.size() >= capacity)
                throw new IOException("feedback queue filled");
            byte[] bytes = Arrays.copyOfRange(packet.getData(), packet.getOffset(), packet.getOffset() + packet.getLength());
            pending.add(new DatagramPacket(bytes, bytes.length, packet.getSocketAddress()));
        } else {
            super.send(packet);
        }
    }

    public synchronized void release() throws IOException {
        hold = false;
        for (var packet : pending)
            super.send(packet);
        pending.clear();
    }
}
