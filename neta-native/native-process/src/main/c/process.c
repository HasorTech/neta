/* Licensed under the Apache License, Version 2.0. */
#ifdef _WIN32
#define JNIEXPORT __declspec(dllexport)
#else
#define _GNU_SOURCE
#endif
#include <jni.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define ENTRY(method) Java_net_hasor_neta_internal_natives_process_NativeProcess_##method
#define AGAIN (-2)

static int fail(JNIEnv *env, const char *operation, int code) {
    if (!(*env)->ExceptionCheck(env)) {
        char message[192];
        snprintf(message, sizeof(message), "%s failed (OS error %d)", operation, code);
        jclass type = (*env)->FindClass(env, "java/io/IOException");
        if (type) (*env)->ThrowNew(env, type, message);
    }
    return -1;
}

#ifdef _WIN32
#include "process_windows.h"
#else
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <sys/resource.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif

static int nonblock(int fd) {
    return fcntl(fd, F_SETFL, O_NONBLOCK) < 0 || fcntl(fd, F_SETFD, FD_CLOEXEC) < 0 ? -1 : 0;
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

static void free_vector(char **vector) {
    if (!vector) return;
    for (char **p = vector; *p; ++p) free(*p);
    free(vector);
}

static char **strings(JNIEnv *env, jobjectArray items) {
    jsize count = (*env)->GetArrayLength(env, items);
    char **result = calloc((size_t)count + 1, sizeof(*result));
    if (!result) return NULL;
    for (int i = 0; i < count; ++i) {
        jbyteArray bytes = (*env)->GetObjectArrayElement(env, items, i);
        int length = (*env)->GetArrayLength(env, bytes);
        result[i] = calloc((size_t)length + 1, 1);
        if (result[i]) (*env)->GetByteArrayRegion(env, bytes, 0, length, (jbyte *)result[i]);
        (*env)->DeleteLocalRef(env, bytes);
        if (!result[i] || (*env)->ExceptionCheck(env)) {
            free_vector(result);
            return NULL;
        }
    }
    return result;
}

static int make_pipe(int *fds) {
#ifdef __linux__
    if (pipe2(fds, O_CLOEXEC)) return -1;
#else
    if (pipe(fds)) return -1;
#endif
    // None of our temporary descriptors may alias standard descriptors in a detached JVM.
    for (int i = 0; i < 2; i++) {
        if (fds[i] < 3) {
            int copy = fcntl(fds[i], F_DUPFD, 3);
            if (copy < 0) return -1;
            close(fds[i]);
            fds[i] = copy;
        }
        if (fcntl(fds[i], F_SETFD, FD_CLOEXEC) < 0) return -1;
    }
    return 0;
}

static void close_pair(int *pair) {
    if (pair[0] >= 0) close(pair[0]);
    if (pair[1] >= 0) close(pair[1]);
}

static void exec_failure(int pipefd) {
    int code = errno;
    while (write(pipefd, &code, sizeof(code)) < 0 && errno == EINTR) {}
    _exit(127);
}

static pid_t wait_child(pid_t pid, int *status, int flags) {
    pid_t result;
    do {
        result = waitpid(pid, status, flags);
    } while (result < 0 && errno == EINTR);
    return result;
}

// Only async-signal-safe calls are permitted between fork and execve.
static void launch(char **paths, char **args, char **vars, int in, int out, int err, int status, long limit) {
    if (setpgid(0, 0) || dup2(in, 0) < 0 || dup2(out, 1) < 0 || dup2(err, 2) < 0) exec_failure(status);
    if (dup2(status, 3) < 0 || fcntl(3, F_SETFD, FD_CLOEXEC) < 0) exec_failure(status);
#ifdef SYS_close_range
    if (syscall(SYS_close_range, 4, ~0U, 0) < 0)
#endif
    {
        for (long fd = 4; fd < limit; ++fd) close((int)fd);
    }
    struct sigaction reset = {0};
    reset.sa_handler = SIG_DFL;
    sigemptyset(&reset.sa_mask);
    for (int s = 1; s < NSIG; ++s) sigaction(s, &reset, NULL);
    sigprocmask(SIG_SETMASK, &reset.sa_mask, NULL);
    if (paths[0][0] && chdir(paths[0]) < 0) exec_failure(3);
    execve(paths[1], args, vars);
    exec_failure(3);
}

JNIEXPORT void JNICALL ENTRY(start)(JNIEnv *env, jobject self, jobjectArray paths, jobjectArray command,
                                    jobjectArray environment, jboolean merge, jlongArray handles) {
    (void)self;
    char **files = strings(env, paths);
    char **args = strings(env, command);
    char **vars = strings(env, environment);
    int input[2] = {-1, -1}, output[2] = {-1, -1}, error[2] = {-1, -1}, status[2] = {-1, -1};
    int code = 0;
    pid_t pid = -1;
    long limit = sysconf(_SC_OPEN_MAX);
    if (limit < 4) limit = 65536;
    if (!files || !args || !vars) {
        code = ENOMEM;
        goto cleanup;
    }
    if (make_pipe(input) || make_pipe(output) || (!merge && make_pipe(error)) || make_pipe(status) ||
        nonblock(input[1]) || nonblock(output[0]) || (!merge && nonblock(error[0]))) {
        code = errno;
        goto cleanup;
    }
    pid = fork();
    if (pid < 0) {
        code = errno;
        goto cleanup;
    }
    if (!pid) launch(files, args, vars, input[0], output[1], merge ? output[1] : error[1], status[1], limit);
    close(status[1]);
    status[1] = -1;
    ssize_t n;
    do {
        n = read(status[0], &code, sizeof(code));
    } while (n < 0 && errno == EINTR);
    if (n < 0) code = errno;
    if (!code) {
        int watch = -1;
#ifdef SYS_pidfd_open
        watch = (int)syscall(SYS_pidfd_open, pid, 0);
#endif
        jlong h[] = {pid, input[1], output[0], error[0], watch, pid};
        (*env)->SetLongArrayRegion(env, handles, 0, 6, h);
        input[1] = output[0] = error[0] = -1;
    }
cleanup:
    close_pair(input);
    close_pair(output);
    close_pair(error);
    close_pair(status);
    free_vector(files);
    free_vector(args);
    free_vector(vars);
    if (code) {
        if (pid > 0) {
            kill(pid, SIGKILL);
            wait_child(pid, NULL, 0);
        }
        fail(env, "Process launch", code);
    }
}

JNIEXPORT jint JNICALL ENTRY(read)(JNIEnv *env, jobject self, jlong fd, jbyteArray bytes, jint size) {
    (void)self;
    jbyte *buf = (*env)->GetByteArrayElements(env, bytes, NULL);
    if (!buf) return -1;
    ssize_t result;
    do {
        result = read((int)fd, buf, size);
    } while (result < 0 && errno == EINTR);
    int error = errno;
    (*env)->ReleaseByteArrayElements(env, bytes, buf, result > 0 ? 0 : JNI_ABORT);
    if (result < 0) return error == EAGAIN ? AGAIN : fail(env, "Process output", error);
    return result == 0 ? -1 : (jint)result;
}

JNIEXPORT jint JNICALL ENTRY(write)(JNIEnv *env, jobject self, jlong fd, jbyteArray bytes, jint offset, jint size) {
    (void)self;
    jbyte *buf = (*env)->GetByteArrayElements(env, bytes, NULL);
    if (!buf) return -1;
    ssize_t result;
    do {
        result = write((int)fd, buf + offset, size);
    } while (result < 0 && errno == EINTR);
    int error = errno;
    (*env)->ReleaseByteArrayElements(env, bytes, buf, JNI_ABORT);
    if (result < 0) return error == EAGAIN ? AGAIN : fail(env, "Process stdin", error);
    return (jint)result;
}

JNIEXPORT void JNICALL ENTRY(close)(JNIEnv *env, jobject self, jlong fd) {
    (void)env;
    (void)self;
    close((int)fd);
}

JNIEXPORT jint JNICALL ENTRY(number)(JNIEnv *env, jobject self, jstring name) {
    (void)self;
    const char *item = (*env)->GetStringUTFChars(env, name, NULL);
    if (!item) return -1;
    int result = -1;
    if (!strcmp("CHECK", item)) result = 0;
#define SIGNAL(n) else if (!strcmp(#n, item)) result = SIG##n
    SIGNAL(HUP);
    SIGNAL(INT);
    SIGNAL(TERM);
    SIGNAL(KILL);
    SIGNAL(PIPE);
    SIGNAL(STOP);
    SIGNAL(CONT);
    (*env)->ReleaseStringUTFChars(env, name, item);
    return result;
}

JNIEXPORT jboolean JNICALL ENTRY(signal)(JNIEnv *env, jobject self, jlong group, jlong pid, jint signal) {
    (void)self;
    if (group <= 1 || pid < 0 || signal < 0) return JNI_FALSE;
    if (pid > 0 && getpgid((pid_t)pid) != (pid_t)group) return JNI_FALSE;
    if (kill((pid_t)(pid ? pid : -group), signal) == 0) return JNI_TRUE;
    if (errno != ESRCH) fail(env, "Process signal", errno);
    return JNI_FALSE;
}

JNIEXPORT jboolean JNICALL ENTRY(member)(JNIEnv *env, jobject self, jlong group, jlong pid) {
    (void)env;
    (void)self;
    return group > 1 && getpgid((pid_t)pid) == (pid_t)group;
}

JNIEXPORT jboolean JNICALL ENTRY(waitExit)(JNIEnv *env, jobject self, jlong handle, jintArray status, jboolean block) {
    (void)self;
    int state = 0;
    pid_t child = wait_child((pid_t)handle, &state, block ? 0 : WNOHANG);
    if (!child) return JNI_FALSE;
    if (child < 0 && errno != ECHILD) {
        fail(env, "waitpid", errno);
        return JNI_FALSE;
    }
    jint result[] = {-1, -1, -1};
    if (child > 0) {
        if (WIFEXITED(state)) result[0] = WEXITSTATUS(state);
        if (WIFSIGNALED(state)) {
            result[1] = WTERMSIG(state);
#ifdef WCOREDUMP
            result[2] = WCOREDUMP(state) ? 1 : 0;
#endif
        }
    }
    (*env)->SetIntArrayRegion(env, status, 0, 3, result);
    return JNI_TRUE;
}

JNIEXPORT void JNICALL ENTRY(release)(JNIEnv *env, jobject self, jlong handle) {
    (void)env;
    (void)self;
    (void)handle;
}
#endif
