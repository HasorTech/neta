/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.handshake;
import java.io.ByteArrayOutputStream;
import java.util.function.Consumer;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicException;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsSessionTicket;

/** Owns the CRYPTO byte stream in the application packet number space. */
public final class QuicPostHandshakeCrypto {
    private final QuicCryptoReassembler incoming = new QuicCryptoReassembler(QuicCryptoReassembler.DEFAULT_LIMIT);
    private final byte[]                header   = new byte[4];
    private final boolean               clientMode;
    private final boolean               sslEnabled;
    private final Object                sendLock = new Object();
    private       long                  sendOffset;
    private       int                   headerLength;
    private       int                   bodyRemaining;
    private       ByteArrayOutputStream ticketBody;

    public QuicPostHandshakeCrypto(boolean clientMode, boolean sslEnabled) {
        this.clientMode = clientMode;
        this.sslEnabled = sslEnabled;
    }

    public void send(byte[] message, Consumer<byte[]> sendFrame) {
        synchronized (this.sendLock) {
            // Every part fits the base path MTU, including a maximum-length destination CID.
            int offset = 0;
            while (offset < message.length) {
                int length = Math.min(900, message.length - offset);
                sendFrame.accept(QuicControlFrames.buildCryptoFrame(this.sendOffset, message, offset, length));
                offset += length;
                this.sendOffset += length;
            }
        }
    }

    public boolean receive(long offset, byte[] payload, int position, int length, TicketConsumer tickets) throws QuicException {
        synchronized (this.incoming) {
            if (this.incoming.isFinished()) {
                return false;
            }
            this.incoming.append(offset, payload, position, length);
            processContiguous(this.incoming.drainContiguous(), tickets);
            return true;
        }
    }

    int retainedCapacity() {
        synchronized (this.incoming) {
            return this.incoming.retainedCapacity();
        }
    }

    public void finishReceiving() {
        synchronized (this.incoming) {
            this.incoming.finish();
            this.ticketBody = null;
        }
    }

    /**
     * Processes post-handshake CRYPTO data received in 1-RTT packets, such as NewSessionTicket
     * (0x04). Per RFC 9001 §6 a peer that receives a TLS KeyUpdate (0x18) over QUIC MUST close
     * the connection with a CRYPTO_ERROR carrying the TLS {@code unexpected_message} alert.
     */
    private void processContiguous(byte[] data, TicketConsumer tickets) throws QuicException {
        if (data == null) {
            return;
        }

        int offset = 0;
        while (offset < data.length) {
            if (this.bodyRemaining > 0) {
                int count = Math.min(this.bodyRemaining, data.length - offset);
                if (this.ticketBody != null) {
                    this.ticketBody.write(data, offset, count);
                }
                this.bodyRemaining -= count;
                if (this.ticketBody != null && this.bodyRemaining == 0) {
                    byte[] body = this.ticketBody.toByteArray();
                    this.ticketBody = null;
                    try {
                        tickets.accept(body);
                    } catch (QuicException failure) {
                        throw failure;
                    } catch (Exception failure) {
                        throw new QuicException(QuicErrorCode.INTERNAL_ERROR, "Cannot process TLS session ticket", failure);
                    }
                }
                offset += count;
                continue;
            }

            int count = Math.min(4 - this.headerLength, data.length - offset);
            System.arraycopy(data, offset, this.header, this.headerLength, count);
            this.headerLength += count;
            offset += count;
            if (this.headerLength < 4) {
                return;
            }

            this.headerLength = 0;
            int type = this.header[0] & 255;
            // RFC 9001 section 4.4 specifies a transport error for a server's post-handshake CertificateRequest.
            if (type == 13 && this.clientMode && this.sslEnabled) {
                throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Post-handshake client authentication is forbidden in QUIC");
            }
            if (type == 0x18 || this.sslEnabled && (!this.clientMode || type != 4)) {
                throw new QuicException(QuicErrorCode.CRYPTO_ERROR_UNEXPECTED_MESSAGE, "Unexpected post-handshake TLS message " + type);
            }

            this.bodyRemaining = (this.header[1] & 255) << 16 | (this.header[2] & 255) << 8 | this.header[3] & 255;
            if (this.sslEnabled) {
                QuicTlsSessionTicket.checkTicketBodyLength(this.bodyRemaining);
                this.ticketBody = new ByteArrayOutputStream();
            }
        }
    }

    @FunctionalInterface
    public interface TicketConsumer {
        void accept(byte[] ticketBody) throws Exception;
    }
}
