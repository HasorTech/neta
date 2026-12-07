/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.parameter;
import java.nio.ByteBuffer;
import net.hasor.neta.channel.transport.quic.QuicErrorCode;
import net.hasor.neta.channel.transport.quic.QuicException;
import net.hasor.neta.channel.transport.quic.QuicVersion;

/** Wire encoding and downgrade validation of RFC 9368 version_information. */
public final class QuicVersionInformation {
    public static final  int  PARAMETER                 = 0x11;
    private static final long VERSION_NEGOTIATION_ERROR = 0x11;

    private QuicVersionInformation() {
    }

    public static byte[] encode(int version, boolean client, boolean offerCompatible) {
        if (offerCompatible) {
            int alternate = version == QuicVersion.VERSION_1 ? QuicVersion.VERSION_2 : QuicVersion.VERSION_1;
            return ByteBuffer.allocate(12).putInt(version).putInt(version).putInt(alternate).array();
        }
        if (client) {
            return ByteBuffer.allocate(8).putInt(version).putInt(version).array();
        }
        return ByteBuffer.allocate(12).putInt(version).putInt(QuicVersion.VERSION_1).putInt(QuicVersion.VERSION_2).array();
    }

    public static int selectVersion(int originalVersion, int[] versions) {
        int selected = 0;
        for (int version : versions) {
            if (preference(originalVersion, version) > preference(originalVersion, selected)) {
                selected = version;
            }
        }

        return selected;
    }

    private static int preference(int originalVersion, int version) {
        if (version == 0) {
            return 0;
        }
        if (version == originalVersion) {
            return 3;
        }
        if (version == QuicVersion.VERSION_2) {
            return 2;
        }

        return version == QuicVersion.VERSION_1 ? 1 : 0;
    }

    public static void validate(byte[] parameters, int version, boolean client, int originalVersion) throws QuicException {
        validate(parameters, version, client, originalVersion, version);
    }

    public static QuicVersion selectServerVersion(byte[] parameters, QuicVersion first, QuicVersion preferred) throws QuicException {
        int selected = validate(parameters, first.getVersion(), false, 0, preferred.getVersion());
        return QuicVersion.fromVersion(selected);
    }

    private static int validate(byte[] parameters, int version, boolean client, int originalVersion, int preferred) throws QuicException {
        boolean seen = false;
        boolean preferredAvailable = false;
        try {
            QuicTransportParameterReader reader = new QuicTransportParameterReader(parameters, client);
            while (reader.hasNext()) {
                reader.next();
                if (reader.getType() == PARAMETER) {
                    seen = true;
                    preferredAvailable = validateValue(ByteBuffer.wrap(parameters, reader.getValueStart(), reader.getValueLength()), version, client, originalVersion, preferred);
                }
            }
        } catch (IllegalArgumentException | IndexOutOfBoundsException invalid) {
            throw new QuicException(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, "Malformed transport parameter envelope", invalid);
        }
        // RFC 9368 section 8 treats an absent v1 parameter as a v1-only list,
        // including when v1 was selected after Version Negotiation.
        if (!seen && version == QuicVersion.VERSION_2) {
            throw new QuicException(VERSION_NEGOTIATION_ERROR, "Missing required version_information");
        }
        return preferredAvailable ? preferred : version;
    }

    private static boolean validateValue(ByteBuffer value, int version, boolean client, int originalVersion, int preferred) throws QuicException {
        if (value.remaining() < 4 || value.remaining() % 4 != 0) {
            throw malformed("Invalid version_information length");
        }

        int chosen = value.getInt();
        if (chosen == 0) {
            throw malformed("Zero chosen version");
        }

        boolean preferredAvailable = false;
        boolean chosenAvailable = false;
        boolean empty = !value.hasRemaining();
        int selected = version;

        while (value.hasRemaining()) {
            int available = value.getInt();
            if (available == 0) {
                throw malformed("Zero available version");
            }

            preferredAvailable |= available == preferred;
            chosenAvailable |= available == chosen;
            if (preference(originalVersion, available) > preference(originalVersion, selected)) {
                selected = available;
            }
        }
        if (!client && !chosenAvailable) {
            throw malformed("Client chosen version is not available");
        }
        if (chosen != version) {
            throw new QuicException(VERSION_NEGOTIATION_ERROR, "Chosen version differs from connection version");
        }
        boolean validatingClientSelection = client && originalVersion != 0;
        if (validatingClientSelection && (empty || selected != version)) {
            throw new QuicException(VERSION_NEGOTIATION_ERROR, "Authenticated versions contradict Version Negotiation");
        }
        return preferredAvailable;
    }

    private static QuicException malformed(String message) {
        return new QuicException(QuicErrorCode.TRANSPORT_PARAMETER_ERROR, message);
    }
}
