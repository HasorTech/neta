/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.raft.model;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import static net.hasor.raft.model.RaftConstants.MAX_CLUSTER_ID_BYTES;
import static net.hasor.raft.model.RaftConstants.MAX_NODE_ID_BYTES;

/** Validation and encoding of Raft identifiers. */
public final class RaftIdUtils {
    private RaftIdUtils() {
    }

    // Cluster identifiers retain their configured UTF-8 representation.

    public static String validateClusterId(String id) {
        clusterIdBytes(id);
        return id;
    }

    public static void writeClusterId(DataOutput out, String id) throws IOException {
        byte[] bytes = clusterIdBytes(id);
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    public static String readClusterId(DataInput in) throws IOException {
        int length = in.readUnsignedShort();
        if (length == 0 || length > MAX_CLUSTER_ID_BYTES) {
            throw new IOException("Invalid Raft cluster ID length");
        }

        byte[] bytes = new byte[length];
        in.readFully(bytes);
        String id = new String(bytes, StandardCharsets.UTF_8);
        if (id.isBlank() || !Arrays.equals(bytes, id.getBytes(StandardCharsets.UTF_8))) {
            throw new IOException("Invalid UTF-8 Raft cluster ID");
        }
        return id;
    }

    private static byte[] clusterIdBytes(String id) {
        if (id == null || id.isBlank() || id.length() > MAX_CLUSTER_ID_BYTES) {
            throw new IllegalArgumentException("Raft cluster ID must be nonblank and at most " + MAX_CLUSTER_ID_BYTES + " UTF-8 bytes");
        }

        byte[] bytes = id.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_CLUSTER_ID_BYTES || !id.equals(new String(bytes, StandardCharsets.UTF_8))) {
            throw new IllegalArgumentException("Raft cluster ID must be valid UTF-8 and at most " + MAX_CLUSTER_ID_BYTES + " bytes");
        }
        return bytes;
    }

    /** Returns the canonical address ID or the original logical ID. */
    public static String validateNodeId(String id) {
        if (id == null || id.isEmpty() || id.length() > MAX_NODE_ID_BYTES) {
            throw invalidNodeId();
        }
        int separator = id.lastIndexOf(':');
        if (separator >= 0) {
            int port = decimal(id.substring(separator + 1), 5, 65535);
            if (port == 0) {
                throw invalidNodeId();
            }
            String host = id.substring(0, separator);
            if (host.startsWith("[") && host.endsWith("]") && host.length() > 2) {
                String address = ipv6(host.substring(1, host.length() - 1));
                return "[" + address + "]:" + port;
            }
            return ipv4(host) + ":" + port;
        }

        for (int i = 0; i < id.length(); i++) {
            char ch = id.charAt(i);
            boolean alphanumeric = ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9';
            if (!alphanumeric && ch != '.' && ch != '-' && ch != '_') {
                throw invalidNodeId();
            }
        }
        return id;
    }

    private static String ipv4(String host) {
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) {
            throw invalidNodeId();
        }
        int first = decimal(parts[0], 3, 255);
        int second = decimal(parts[1], 3, 255);
        int third = decimal(parts[2], 3, 255);
        int fourth = decimal(parts[3], 3, 255);
        if ((first | second | third | fourth) == 0) {
            throw invalidNodeId();
        }
        return first + "." + second + "." + third + "." + fourth;
    }

    private static String ipv6(String host) {
        if (host.indexOf(':') < 0) {
            throw invalidNodeId();
        }
        for (int i = 0; i < host.length(); i++) {
            char ch = host.charAt(i);
            boolean digit = ch >= '0' && ch <= '9';
            boolean hexLetter = ch >= 'a' && ch <= 'f' || ch >= 'A' && ch <= 'F';
            if (!digit && !hexLetter && ch != ':' && ch != '.') {
                throw invalidNodeId();
            }
        }

        byte[] address;
        try {
            // The brackets and restricted character set limit parsing to numeric IPv6.
            address = InetAddress.getByName("[" + host + "]").getAddress();
        } catch (UnknownHostException failure) {
            throw invalidNodeId();
        }
        if (address.length == 4) {
            // Java unwraps mapped addresses into four bytes. Preserve the bracketed IPv6 ID.
            String mapped = Byte.toUnsignedInt(address[0]) + "." + Byte.toUnsignedInt(address[1]) + "." + Byte.toUnsignedInt(address[2]) + "." + Byte.toUnsignedInt(address[3]);
            return "::ffff:" + ipv4(mapped);
        }
        return formatIpv6(address);
    }

    private static String formatIpv6(byte[] address) {
        int[] groups = new int[8];
        int longestStart = -1;
        int longestLength = 1;
        int zeroRun = 0;
        for (int i = 0; i < groups.length; i++) {
            int high = Byte.toUnsignedInt(address[2 * i]);
            int low = Byte.toUnsignedInt(address[2 * i + 1]);
            groups[i] = (high << 8) | low;
            if (groups[i] != 0) {
                zeroRun = 0;
            } else if (++zeroRun > longestLength) {
                longestStart = i - zeroRun + 1;
                longestLength = zeroRun;
            }
        }
        if (longestLength == groups.length) {
            throw invalidNodeId();
        }

        StringBuilder result = new StringBuilder();
        for (int i = 0; i < groups.length; ) {
            if (i == longestStart) {
                result.append("::");
                i += longestLength;
            } else {
                if (i > 0 && result.charAt(result.length() - 1) != ':') {
                    result.append(':');
                }
                result.append(Integer.toHexString(groups[i++]));
            }
        }
        return result.toString();
    }

    private static int decimal(String text, int maxDigits, int maxValue) {
        if (text.isEmpty() || text.length() > maxDigits) {
            throw invalidNodeId();
        }
        int value = 0;
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch < '0' || ch > '9') {
                throw invalidNodeId();
            }
            value = value * 10 + ch - '0';
        }
        if (value > maxValue) {
            throw invalidNodeId();
        }
        return value;
    }

    private static IllegalArgumentException invalidNodeId() {
        return new IllegalArgumentException("Raft node ID must be IPv4:port, [IPv6]:port, or a logical ID" + " of 1 to " + MAX_NODE_ID_BYTES + " ASCII letters, digits, dots, hyphens or underscores");
    }

    public static void writeNodeId(DataOutput out, String id) throws IOException {
        if (id == null) {
            out.writeShort(0);
            return;
        }
        byte[] bytes = checkedNodeId(id).getBytes(StandardCharsets.US_ASCII);
        out.writeShort(bytes.length);
        out.write(bytes);
    }

    public static String readNodeId(DataInput in) throws IOException {
        String id = readOptionalNodeId(in);
        if (id == null) {
            throw new IOException("Missing Raft node ID");
        }
        return id;
    }

    public static String readOptionalNodeId(DataInput in) throws IOException {
        int size = in.readUnsignedShort();
        if (size == 0) {
            return null;
        }
        if (size > MAX_NODE_ID_BYTES) {
            throw new IOException("Invalid Raft node ID length");
        }

        byte[] bytes = new byte[size];
        in.readFully(bytes);
        return checkedNodeId(new String(bytes, StandardCharsets.US_ASCII));
    }

    private static String checkedNodeId(String id) throws IOException {
        try {
            return validateNodeId(id);
        } catch (IllegalArgumentException failure) {
            throw new IOException("Invalid Raft node ID", failure);
        }
    }
}
