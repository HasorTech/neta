/* Licensed under the Apache License, Version 2.0. */
#ifdef _WIN32
#define JNIEXPORT __declspec(dllexport)
#else
#define _GNU_SOURCE
#endif
#include <jni.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>

#define ENTRY(method) Java_net_hasor_neta_internal_natives_unix_NativeUnix_##method
#define AGAIN (-2)

#ifdef _WIN32
#include <winsock2.h>
typedef SOCKET socket_t;
typedef int addr_len;
struct sockaddr_un { unsigned short sun_family; char sun_path[108]; };
#define close_socket closesocket
#define errcode() WSAGetLastError()
#define interrupted WSAEINTR
#define pending WSAEWOULDBLOCK
#define MSG_NOSIGNAL 0

JNIEXPORT jint JNICALL JNI_OnLoad(JavaVM *vm, void *reserved) {
    (void)vm;
    (void)reserved;
    WSADATA data;
    return WSAStartup(MAKEWORD(2, 2), &data) ? JNI_ERR : JNI_VERSION_1_8;
}

JNIEXPORT void JNICALL JNI_OnUnload(JavaVM *vm, void *reserved) {
    (void)vm;
    (void)reserved;
    WSACleanup();
}

static int nonblock(socket_t socket) {
    u_long on = 1;
    SetHandleInformation((HANDLE)socket, HANDLE_FLAG_INHERIT, 0);
    return ioctlsocket(socket, FIONBIO, &on);
}
#else
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
typedef int socket_t;
typedef socklen_t addr_len;
#define close_socket close
#define errcode() errno
#define interrupted EINTR
#define pending EAGAIN
#define INVALID_SOCKET (-1)
#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

static int nonblock(socket_t socket) {
    return fcntl(socket, F_SETFL, O_NONBLOCK) < 0 || fcntl(socket, F_SETFD, FD_CLOEXEC) < 0 ? -1 : 0;
}
#endif

static int fail(JNIEnv *env, const char *operation, int code) {
    if (!(*env)->ExceptionCheck(env)) {
        char message[192];
        snprintf(message, sizeof(message), "%s failed (OS error %d)", operation, code);
        jclass type = (*env)->FindClass(env, "java/io/IOException");
        if (type) (*env)->ThrowNew(env, type, message);
    }
    return -1;
}

JNIEXPORT jobject JNICALL ENTRY(descriptor)(JNIEnv *env, jobject self, jlong value) {
    (void)self;
    jclass cls = (*env)->FindClass(env, "java/io/FileDescriptor");
    if (!cls) return NULL;
    jmethodID ctor = (*env)->GetMethodID(env, cls, "<init>", "()V");
    jfieldID field = (*env)->GetFieldID(env, cls, "fd", "I");
    if (!ctor || !field) return NULL;
    jobject fd = (*env)->NewObject(env, cls, ctor);
    if (fd) (*env)->SetIntField(env, fd, field, (jint)value);
    return fd;
}

static int kind(int type) {
    switch (type) {
        case 1: return SOCK_STREAM;
#ifndef _WIN32
        case 2: return SOCK_DGRAM;
#ifdef SOCK_SEQPACKET
        case 3: return SOCK_SEQPACKET;
#endif
#endif
        default: return -1;
    }
}

static int address(JNIEnv *env, jbyteArray path, struct sockaddr_un *addr) {
    jsize size = (*env)->GetArrayLength(env, path);
    if (size < 1 || (size_t)size >= sizeof(addr->sun_path)) return fail(env, "Unix path length", size);
    memset(addr, 0, sizeof(*addr));
    addr->sun_family = AF_UNIX;
#ifdef __APPLE__
    addr->sun_len = sizeof(*addr);
#endif
    (*env)->GetByteArrayRegion(env, path, 0, size, (jbyte *)addr->sun_path);
    if (memchr(addr->sun_path, 0, size)) return fail(env, "Invalid Unix path", EINVAL);
    return 0;
}

static void return_address(JNIEnv *env, jbyteArray path, struct sockaddr_un *addr) {
    if (!path) return;
    int size = (int)strnlen(addr->sun_path, sizeof(addr->sun_path));
    int capacity = (*env)->GetArrayLength(env, path);
    if (size > capacity) {
        fail(env, "Unix peer address too long", size);
        return;
    }
    if (size < capacity && size < (int)sizeof(addr->sun_path)) size++;
    (*env)->SetByteArrayRegion(env, path, 0, size, (jbyte *)addr->sun_path);
}

static jlong prepare(JNIEnv *env, socket_t socket) {
    if (socket == INVALID_SOCKET) return fail(env, "Unix socket", errcode());
#ifdef SO_NOSIGPIPE
    int on = 1;
    setsockopt(socket, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
#endif
    if (nonblock(socket) < 0) {
        int code = errcode();
        close_socket(socket);
        return fail(env, "Nonblocking Unix socket", code);
    }
    return (jlong)socket;
}

JNIEXPORT jlong JNICALL ENTRY(open)(JNIEnv *env, jobject self, jint type, jboolean probe) {
    (void)self;
    int mode = kind(type);
    socket_t fd = mode < 0 ? INVALID_SOCKET : socket(AF_UNIX, mode, 0);
    if (probe) {
        if (fd != INVALID_SOCKET) close_socket(fd);
        return fd == INVALID_SOCKET ? -1 : 0;
    }
    return prepare(env, fd);
}

JNIEXPORT void JNICALL ENTRY(bind)(JNIEnv *env, jobject self, jlong fd, jbyteArray path) {
    (void)self;
    struct sockaddr_un addr;
    if (address(env, path, &addr) < 0) return;
    if (bind((socket_t)fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) fail(env, "Unix bind", errcode());
}

JNIEXPORT void JNICALL ENTRY(listen)(JNIEnv *env, jobject self, jlong fd, jint backlog) {
    (void)self;
    if (listen((socket_t)fd, backlog) < 0) fail(env, "Unix listen", errcode());
}

JNIEXPORT jlong JNICALL ENTRY(accept)(JNIEnv *env, jobject self, jlong fd, jbyteArray peer) {
    (void)self;
    struct sockaddr_un addr = {0};
    addr_len size = sizeof(addr);
    socket_t result = accept((socket_t)fd, (struct sockaddr *)&addr, &size);
    if (result == INVALID_SOCKET && (errcode() == pending || errcode() == interrupted)) return AGAIN;
    if (result != INVALID_SOCKET) {
        return_address(env, peer, &addr);
        if ((*env)->ExceptionCheck(env)) {
            close_socket(result);
            return -1;
        }
    }
    return prepare(env, result);
}

JNIEXPORT jint JNICALL ENTRY(connect)(JNIEnv *env, jobject self, jlong fd, jbyteArray path) {
    (void)self;
    if (!path) {
        int error = 0;
        addr_len n = sizeof(error);
        if (getsockopt((socket_t)fd, SOL_SOCKET, SO_ERROR, (void *)&error, &n) < 0) error = errcode();
        return error == 0 ? 0 : fail(env, "Unix connect", error);
    }
    struct sockaddr_un addr;
    if (address(env, path, &addr) < 0) return -1;
    if (!connect((socket_t)fd, (struct sockaddr *)&addr, sizeof(addr))) return 0;
    int error = errcode();
#ifdef _WIN32
    if (error == pending || error == WSAEINPROGRESS) return 1;
#else
    if (error == EINPROGRESS || error == EINTR) return 1;
    if (error == EAGAIN) return AGAIN;
#endif
    return fail(env, "Unix connect", error);
}

JNIEXPORT jint JNICALL ENTRY(read)(JNIEnv *env, jobject self, jlong fd, jbyteArray bytes, jint limit, jbyteArray peer) {
    (void)self;
    struct sockaddr_un addr = {0};
    addr_len size = sizeof(addr);
    jbyte *buf = (*env)->GetByteArrayElements(env, bytes, NULL);
    if (!buf) return -1;
    int result;
    do {
        result = (int)recvfrom((socket_t)fd, (char *)buf, limit, 0, peer ? (struct sockaddr *)&addr : NULL, peer ? &size : NULL);
    } while (result < 0 && errcode() == interrupted);
    int error = errcode();
    (*env)->ReleaseByteArrayElements(env, bytes, buf, result > 0 ? 0 : JNI_ABORT);
    if (result < 0) return error == pending ? AGAIN : fail(env, "Unix receive", error);
    return_address(env, peer, &addr);
    return result;
}

JNIEXPORT jint JNICALL ENTRY(write)(JNIEnv *env, jobject self, jlong fd, jbyteArray bytes, jint offset, jint count, jbyteArray peer) {
    (void)self;
    struct sockaddr_un addr;
    if (peer && address(env, peer, &addr) < 0) return -1;
    jbyte *buf = (*env)->GetByteArrayElements(env, bytes, NULL);
    if (!buf) return -1;
    int result;
    do {
        result = (int)sendto((socket_t)fd, (char *)buf + offset, count, MSG_NOSIGNAL, peer ? (struct sockaddr *)&addr : NULL, peer ? sizeof(addr) : 0);
    } while (result < 0 && errcode() == interrupted);
    int error = errcode();
    (*env)->ReleaseByteArrayElements(env, bytes, buf, JNI_ABORT);
    if (result < 0) return error == pending ? AGAIN : fail(env, "Unix send", error);
    return result;
}

JNIEXPORT void JNICALL ENTRY(shutdown)(JNIEnv *env, jobject self, jlong fd, jint how) {
    (void)self;
    if (shutdown((socket_t)fd, how) < 0) {
        int error = errcode();
#ifdef _WIN32
        if (error == WSAENOTCONN) return;
#else
        if (error == ENOTCONN) return;
#endif
        fail(env, "Unix shutdown", error);
    }
}

JNIEXPORT void JNICALL ENTRY(close)(JNIEnv *env, jobject self, jlong fd) {
    (void)env;
    (void)self;
    close_socket((socket_t)fd);
}
