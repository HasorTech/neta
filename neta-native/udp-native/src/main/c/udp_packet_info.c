/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#ifdef _WIN32
/* Win64 has a single calling convention. Export the JNI entries when using the build JDK's headers. */
#define JNIEXPORT __declspec(dllexport)
#else
#define _GNU_SOURCE
#endif
#ifdef __APPLE__
#define __APPLE_USE_RFC_3542
#endif
#include <jni.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#include <mswsock.h>
typedef SOCKET udp_socket;
typedef WSAMSG udp_message;
typedef WSACMSGHDR udp_control;
typedef WSABUF udp_buffer;
#define SOCKET_INVALID INVALID_SOCKET
#define CONTROL_FIRST WSA_CMSG_FIRSTHDR
#define CONTROL_NEXT WSA_CMSG_NXTHDR
#define CONTROL_DATA WSA_CMSG_DATA
#define CONTROL_LEN WSA_CMSG_LEN
#define CONTROL_SPACE WSA_CMSG_SPACE
#define IN6_BYTES(address) ((address).u.Byte)
#else
#include <errno.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/uio.h>
typedef int udp_socket;
typedef struct msghdr udp_message;
typedef struct cmsghdr udp_control;
typedef struct iovec udp_buffer;
#define SOCKET_INVALID (-1)
#define CONTROL_FIRST CMSG_FIRSTHDR
#define CONTROL_NEXT CMSG_NXTHDR
#define CONTROL_DATA CMSG_DATA
#define CONTROL_LEN CMSG_LEN
#define CONTROL_SPACE CMSG_SPACE
#define IN6_BYTES(address) ((address).s6_addr)
#endif

static int last_socket_error(void) {
#ifdef _WIN32
    return WSAGetLastError();
#else
    return errno;
#endif
}

static int would_block(int error) {
#ifdef _WIN32
    return error == WSAEWOULDBLOCK;
#else
    return error == EAGAIN || error == EWOULDBLOCK;
#endif
}

static void fail(JNIEnv *env, const char *operation, int error) {
    if (!(*env)->ExceptionCheck(env)) {
        char message[160];
        snprintf(message, sizeof(message), "%s failed (socket error %d)", operation, error);
        jclass type = (*env)->FindClass(env, "java/io/IOException");
        if (type != NULL) {
            (*env)->ThrowNew(env, type, message);
        }
    }
}

/* The JDK owns and selects on the socket. The Java owner excludes close during native I/O. */
static udp_socket socket_of(JNIEnv *env, jobject channel) {
    jclass type = (*env)->GetObjectClass(env, channel);
    jmethodID descriptor = (*env)->GetMethodID(env, type, "getFDVal", "()I");
    if (descriptor == NULL) {
        (*env)->ExceptionClear(env);
        fail(env, "JDK DatagramChannel descriptor lookup", 0);
        return SOCKET_INVALID;
    }
    jint number = (*env)->CallIntMethod(env, channel, descriptor);
    if ((*env)->ExceptionCheck(env) || number == -1) {
        return SOCKET_INVALID;
    }
#ifdef _WIN32
    return (SOCKET)(uint32_t)number;
#else
    return (int)number;
#endif
}

static int socket_family(udp_socket socket) {
    struct sockaddr_storage addr;
    socklen_t size = sizeof(addr);
    if (getsockname(socket, (struct sockaddr *)&addr, &size) != 0) {
        return AF_UNSPEC;
    }
    return addr.ss_family;
}

static void configure_message(udp_message *message, udp_buffer *vector, void *data, int length,
                              struct sockaddr_storage *address, int address_size, void *control, int control_size) {
    memset(message, 0, sizeof(*message));
#ifdef _WIN32
    vector->buf = data;
    vector->len = (ULONG)length;
    message->name = (struct sockaddr *)address;
    message->namelen = address_size;
    message->lpBuffers = vector;
    message->dwBufferCount = 1;
    message->Control.buf = control;
    message->Control.len = (ULONG)control_size;
#else
    vector->iov_base = data;
    vector->iov_len = (size_t)length;
    message->msg_name = address;
    message->msg_namelen = (socklen_t)address_size;
    message->msg_iov = vector;
    message->msg_iovlen = 1;
    message->msg_control = control;
    message->msg_controllen = (size_t)control_size;
#endif
}

static int receive_message(udp_socket socket, udp_message *message) {
#ifdef _WIN32
    GUID id = WSAID_WSARECVMSG;
    LPFN_WSARECVMSG receive = NULL;
    DWORD bytes = 0;
    if (WSAIoctl(socket, SIO_GET_EXTENSION_FUNCTION_POINTER, &id, sizeof(id), &receive, sizeof(receive), &bytes, NULL, NULL) != 0
            || receive(socket, message, &bytes, NULL, NULL) != 0) {
        return -1;
    }
    return (int)bytes;
#else
    ssize_t bytes;
    do {
        bytes = recvmsg(socket, message, 0);
    } while (bytes < 0 && errno == EINTR);
    return (int)bytes;
#endif
}

static int send_message(udp_socket socket, udp_message *message) {
#ifdef _WIN32
    DWORD bytes = 0;
    return WSASendMsg(socket, message, 0, &bytes, NULL, NULL) == 0 ? (int)bytes : -1;
#else
    ssize_t bytes;
    do {
        bytes = sendmsg(socket, message, 0);
    } while (bytes < 0 && errno == EINTR);
    return (int)bytes;
#endif
}

JNIEXPORT jlong JNICALL Java_net_hasor_neta_internal_natives_udp_NativeUdpPacketInfo_open0(JNIEnv *env, jclass cls, jobject channel) {
    (void)cls;
    udp_socket socket = socket_of(env, channel);
    if (socket == SOCKET_INVALID) {
        fail(env, "enable UDP packet info", 0);
        return -1;
    }

    int enabled = 1;
    int family = socket_family(socket);
    // Keep the descriptor and address family together for this bound channel.
    jlong handle = ((jlong)family << 32) | (uint32_t)socket;
    if (family == AF_INET6) {
#ifdef _WIN32
        int ipv6_option = IPV6_PKTINFO;
#else
        int ipv6_option = IPV6_RECVPKTINFO;
#endif
        if (setsockopt(socket, IPPROTO_IPV6, ipv6_option, (const char *)&enabled, sizeof(enabled)) != 0) {
            fail(env, "enable IPv6 packet info", last_socket_error());
            return -1;
        }
        int ipv6_only = 0;
        socklen_t option_size = sizeof(ipv6_only);
        if (getsockopt(socket, IPPROTO_IPV6, IPV6_V6ONLY, (char *)&ipv6_only, &option_size) != 0) {
            fail(env, "read IPV6_V6ONLY", last_socket_error());
            return -1;
        }
        if (ipv6_only) {
            return handle;
        }
    } else if (family != AF_INET) {
        fail(env, "read UDP socket family", last_socket_error());
        return -1;
    }

    if (setsockopt(socket, IPPROTO_IP, IP_PKTINFO, (const char *)&enabled, sizeof(enabled)) != 0) {
        fail(env, "enable IPv4 packet info", last_socket_error());
    }
    return handle;
}

JNIEXPORT jint JNICALL Java_net_hasor_neta_internal_natives_udp_NativeUdpPacketInfo_receivePacket0(JNIEnv *env, jclass cls,
        jlong handle, jobject buffer, jint capacity, jbyteArray local, jbyteArray remote, jintArray metadata) {
    (void)cls;
    unsigned char *data = (*env)->GetDirectBufferAddress(env, buffer);
    if (data == NULL || capacity <= 0) {
        fail(env, "invalid UDP receive buffer", 0);
        return -1;
    }
    udp_socket socket = (udp_socket)(uint32_t)handle;

    struct sockaddr_storage from;
    union {
        udp_control alignment;
        unsigned char bytes[CONTROL_SPACE(sizeof(struct in6_pktinfo)) + CONTROL_SPACE(sizeof(struct in_pktinfo))];
    } control;
    udp_message message;
    udp_buffer vector;
    configure_message(&message, &vector, data, capacity, &from, sizeof(from), control.bytes, sizeof(control.bytes));
    int received = receive_message(socket, &message);
    if (received < 0) {
        int error = last_socket_error();
#ifdef _WIN32
        if (error == WSAEMSGSIZE) {
            return -1;
        }
#endif
        if (!would_block(error)) {
            fail(env, "receive UDP packet info", error);
        }
        return -1;
    }
#ifdef _WIN32
    unsigned int flags = message.dwFlags;
#else
    unsigned int flags = (unsigned int)message.msg_flags;
#endif
    if (flags & (MSG_TRUNC | MSG_CTRUNC)) {
        return -1;
    }

    unsigned char *destination = NULL;
    // Address widths, scope IDs, peer port, then the two inline IPv4 addresses.
    jint fields[7] = { 0 };
    for (udp_control *item = CONTROL_FIRST(&message); item != NULL; item = CONTROL_NEXT(&message, item)) {
        if (item->cmsg_level == IPPROTO_IP && item->cmsg_type == IP_PKTINFO && item->cmsg_len >= CONTROL_LEN(sizeof(struct in_pktinfo))) {
            struct in_pktinfo *info = (struct in_pktinfo *)CONTROL_DATA(item);
            destination = (unsigned char *)&info->ipi_addr;
            fields[0] = 4;
            fields[1] = 0;
            break;
        }
        if (item->cmsg_level == IPPROTO_IPV6 && item->cmsg_type == IPV6_PKTINFO && item->cmsg_len >= CONTROL_LEN(sizeof(struct in6_pktinfo))) {
            struct in6_pktinfo *info = (struct in6_pktinfo *)CONTROL_DATA(item);
            destination = IN6_BYTES(info->ipi6_addr);
            fields[0] = 16;
            if (IN6_IS_ADDR_V4MAPPED(&info->ipi6_addr)) {
                destination += 12;
                fields[0] = 4;
            } else if (IN6_IS_ADDR_LINKLOCAL(&info->ipi6_addr)) {
                fields[1] = (jint)info->ipi6_ifindex;
            }
        }
    }
    if (destination == NULL) {
        // Without a destination address this datagram cannot be assigned to a QUIC path.
        return -1;
    }

    const unsigned char *sender;
    if (from.ss_family == AF_INET) {
        struct sockaddr_in *address = (struct sockaddr_in *)&from;
        sender = (const unsigned char *)&address->sin_addr;
        fields[2] = 4;
        fields[4] = ntohs(address->sin_port);
    } else if (from.ss_family == AF_INET6) {
        struct sockaddr_in6 *address = (struct sockaddr_in6 *)&from;
        sender = IN6_BYTES(address->sin6_addr);
        fields[4] = ntohs(address->sin6_port);
        if (IN6_IS_ADDR_V4MAPPED(&address->sin6_addr)) {
            sender += 12;
            fields[2] = 4;
        } else {
            fields[2] = 16;
            fields[3] = (jint)address->sin6_scope_id;
        }
    } else {
        return -1;
    }

    if (fields[0] == 4) {
        uint32_t ip;
        memcpy(&ip, destination, sizeof(ip));
        fields[5] = (jint)ntohl(ip);
    } else {
        (*env)->SetByteArrayRegion(env, local, 0, 16, (const jbyte *)destination);
    }
    if (fields[2] == 4) {
        uint32_t ip;
        memcpy(&ip, sender, sizeof(ip));
        fields[6] = (jint)ntohl(ip);
    } else {
        (*env)->SetByteArrayRegion(env, remote, 0, 16, (const jbyte *)sender);
    }
    (*env)->SetIntArrayRegion(env, metadata, 0, 7, fields);
    return received;
}

JNIEXPORT jint JNICALL Java_net_hasor_neta_internal_natives_udp_NativeUdpPacketInfo_sendPacket0(JNIEnv *env, jclass cls,
        jlong handle, jobject buffer, jbyteArray packet, jint offset, jint length, jbyteArray local, jint local_v4_or_scope,
        jbyteArray remote, jint remote_v4_or_scope, jint remote_port) {
    (void)cls;
    int local_size = local == NULL ? 4 : 16;
    int remote_size = remote == NULL ? 4 : 16;
    udp_socket socket = (udp_socket)(uint32_t)handle;
    if (socket == SOCKET_INVALID || local_size != remote_size) {
        fail(env, "invalid UDP send addresses", 0);
        return 0;
    }

    int family = (int)(handle >> 32);
    struct sockaddr_storage to;
    memset(&to, 0, sizeof(to));
    int address_size;
    if (family == AF_INET && remote_size == 4) {
        struct sockaddr_in *ipv4 = (struct sockaddr_in *)&to;
        ipv4->sin_family = AF_INET;
        ipv4->sin_port = htons((uint16_t)remote_port);
        ipv4->sin_addr.s_addr = htonl((uint32_t)remote_v4_or_scope);
#ifdef __APPLE__
        ipv4->sin_len = sizeof(*ipv4);
#endif
        address_size = sizeof(*ipv4);
    } else if (family == AF_INET6) {
        struct sockaddr_in6 *ipv6 = (struct sockaddr_in6 *)&to;
        ipv6->sin6_family = AF_INET6;
        ipv6->sin6_port = htons((uint16_t)remote_port);
        ipv6->sin6_scope_id = remote_size == 16 ? (uint32_t)remote_v4_or_scope : 0;
        unsigned char *bytes = IN6_BYTES(ipv6->sin6_addr);
        if (remote_size == 4) {
            bytes[10] = bytes[11] = 0xff;
            uint32_t ip = htonl((uint32_t)remote_v4_or_scope);
            memcpy(bytes + 12, &ip, sizeof(ip));
        } else {
            (*env)->GetByteArrayRegion(env, remote, 0, 16, (jbyte *)bytes);
        }
#ifdef __APPLE__
        ipv6->sin6_len = sizeof(*ipv6);
#endif
        address_size = sizeof(*ipv6);
    } else {
        fail(env, "incompatible UDP socket and target family", 0);
        return 0;
    }

    union {
        udp_control alignment;
        unsigned char bytes[CONTROL_SPACE(sizeof(struct in6_pktinfo)) + CONTROL_SPACE(sizeof(struct in_pktinfo))];
    } control = { 0 };
    int control_size = local_size == 4 ? CONTROL_SPACE(sizeof(struct in_pktinfo)) : CONTROL_SPACE(sizeof(struct in6_pktinfo));
    // Direct payloads stay in place. Copy only the requested slice of a small heap packet.
    jbyte scratch[1500];
    jbyte *data;
    jbyte *elements = NULL;
    if (packet == NULL) {
        data = (*env)->GetDirectBufferAddress(env, buffer);
        if (data == NULL) {
            fail(env, "invalid UDP send buffer", 0);
            return 0;
        }
        data += offset;
    } else if ((size_t)length <= sizeof(scratch)) {
        (*env)->GetByteArrayRegion(env, packet, offset, length, scratch);
        data = scratch;
    } else {
        elements = (*env)->GetByteArrayElements(env, packet, NULL);
        if (elements == NULL) {
            return 0;
        }
        data = elements + offset;
    }
    udp_message message;
    udp_buffer vector;
    configure_message(&message, &vector, data, length, &to, address_size, control.bytes, control_size);
    udp_control *item = CONTROL_FIRST(&message);
    if (local_size == 4) {
        item->cmsg_level = IPPROTO_IP;
        item->cmsg_type = IP_PKTINFO;
        item->cmsg_len = CONTROL_LEN(sizeof(struct in_pktinfo));
        struct in_pktinfo *info = (struct in_pktinfo *)CONTROL_DATA(item);
#ifdef _WIN32
        info->ipi_addr.s_addr = htonl((uint32_t)local_v4_or_scope);
#else
        info->ipi_spec_dst.s_addr = htonl((uint32_t)local_v4_or_scope);
#endif
    } else {
        item->cmsg_level = IPPROTO_IPV6;
        item->cmsg_type = IPV6_PKTINFO;
        item->cmsg_len = CONTROL_LEN(sizeof(struct in6_pktinfo));
        struct in6_pktinfo *info = (struct in6_pktinfo *)CONTROL_DATA(item);
        (*env)->GetByteArrayRegion(env, local, 0, 16, (jbyte *)&info->ipi6_addr);
        info->ipi6_ifindex = (unsigned int)local_v4_or_scope;
    }

    int sent = send_message(socket, &message);
    int error = sent < 0 ? last_socket_error() : 0;
    if (elements != NULL) {
        (*env)->ReleaseByteArrayElements(env, packet, elements, JNI_ABORT);
    }
    if (sent < 0) {
        if (!would_block(error)) {
            fail(env, "send UDP packet from selected source", error);
        }
        return 0;
    }
    return sent;
}
