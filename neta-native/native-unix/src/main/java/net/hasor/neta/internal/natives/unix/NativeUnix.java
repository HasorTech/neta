/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.internal.natives.unix;
import java.io.Closeable;
import java.io.FileDescriptor;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectableChannel;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import jdk.nio.Channels;

/** Nonblocking Unix-domain sockets. The caller owns the path created by bind. */
public final class NativeUnix {
    public static final int STREAM        = 1;
    public static final int DATAGRAM      = 2;
    public static final int SEQPACKET     = 3;
    public static final int AGAIN         = -2;
    public static final int ADDRESS_BYTES = 108;

    static {
        new NativeLibraryResolver().load();
    }

    public boolean isSupported(int type) {
        try {
            return this.open(type, true) >= 0;
        } catch (IOException unsupported) {
            return false;
        }
    }

    public Socket open(int type) throws IOException {
        return new Socket(this.open(type, false));
    }

    public byte[] encode(UnixDomainSocketAddress address) {
        return address.getPath().toString().getBytes(StandardCharsets.UTF_8);
    }

    public UnixDomainSocketAddress decode(byte[] address) {
        int length = 0;
        while (length < address.length && address[length] != 0) {
            length++;
        }
        return UnixDomainSocketAddress.of(new String(address, 0, length, StandardCharsets.UTF_8));
    }

    /** A socket owns its descriptor and the optional channel used for readiness notifications. */
    public final class Socket implements Closeable {
        private long              fd;
        private SelectableChannel channel;

        private Socket(long fd) {
            this.fd = fd;
        }

        private long handle() throws ClosedChannelException {
            if (this.fd == -1 || this.channel != null && !this.channel.isOpen()) {
                throw new ClosedChannelException();
            }
            return this.fd;
        }

        /** Borrowed until close. Use selectableChannel() to register with a selector. */
        public synchronized FileDescriptor descriptor() throws IOException {
            return NativeUnix.this.descriptor(this.handle());
        }

        /** Closing the socket or its non-blocking channel releases the descriptor after the last key is removed. */
        public synchronized SelectableChannel selectableChannel() throws IOException {
            long handle = this.handle();
            if (this.channel == null) {
                FileDescriptor descriptor = NativeUnix.this.descriptor(handle);
                this.channel = Channels.readWriteSelectableChannel(descriptor, new Channels.SelectableChannelCloser() {
                    @Override
                    public void implCloseChannel(SelectableChannel channel) {
                        if (!channel.isRegistered()) {
                            release();
                        }
                    }

                    @Override
                    public void implReleaseChannel(SelectableChannel channel) {
                        release();
                    }
                }).configureBlocking(false);
            }
            return this.channel;
        }

        public synchronized void bind(UnixDomainSocketAddress address) throws IOException {
            NativeUnix.this.bind(this.handle(), encode(address));
        }

        public synchronized void listen(int backlog) throws IOException {
            NativeUnix.this.listen(this.handle(), backlog);
        }

        /** Returns null when no connection is ready. The optional peer buffer receives the source path. */
        public synchronized Socket accept(byte[] peer) throws IOException {
            long accepted = NativeUnix.this.accept(this.handle(), peer);
            return accepted == AGAIN ? null : new Socket(accepted);
        }

        /** Zero means connected, AGAIN means retry, 1 means wait for writability then pass null to finish. */
        public synchronized int connect(byte[] address) throws IOException {
            return NativeUnix.this.connect(this.handle(), address);
        }

        /** Returns AGAIN if not readable. Zero is EOF on streams and a valid length for datagrams. */
        public synchronized int read(byte[] data, int limit, byte[] peer) throws IOException {
            Objects.checkFromIndexSize(0, limit, data.length);
            return NativeUnix.this.read(this.handle(), data, limit, peer);
        }

        /** Pass a destination for unconnected datagrams, null for a connected socket. */
        public synchronized int write(byte[] data, int offset, int length, byte[] destination) throws IOException {
            Objects.checkFromIndexSize(offset, length, data.length);
            return NativeUnix.this.write(this.handle(), data, offset, length, destination);
        }

        public synchronized void shutdownInput() throws IOException {
            NativeUnix.this.shutdown(this.handle(), 0);
        }

        public synchronized void shutdownOutput() throws IOException {
            NativeUnix.this.shutdown(this.handle(), 1);
        }

        @Override
        public void close() {
            SelectableChannel current;
            synchronized (this) {
                current = this.channel;
                if (current == null) {
                    this.release();
                    return;
                }
            }

            // The channel's close callback can acquire the socket lock from another thread.
            try {
                current.close();
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        private synchronized void release() {
            if (this.fd != -1) {
                NativeUnix.this.close(this.fd);
                this.fd = -1;
            }
        }
    }

    private native long open(int type, boolean probe) throws IOException;

    private native void bind(long fd, byte[] path) throws IOException;

    private native void listen(long fd, int backlog) throws IOException;

    private native long accept(long fd, byte[] peer) throws IOException;

    private native int connect(long fd, byte[] path) throws IOException;

    private native void shutdown(long fd, int how) throws IOException;

    private native FileDescriptor descriptor(long fd) throws IOException;

    private native int read(long fd, byte[] data, int limit, byte[] peer) throws IOException;

    private native int write(long fd, byte[] data, int offset, int count, byte[] destination) throws IOException;

    private native void close(long fd);
}
