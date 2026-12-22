/* Licensed under the Apache License, Version 2.0. */
#include <windows.h>

JNIEXPORT jobject JNICALL ENTRY(descriptor)(JNIEnv *env, jobject self, jlong value) {
    (void)env;
    (void)self;
    (void)value;
    return NULL;
}

typedef struct {
    HANDLE pipe;
    OVERLAPPED async;
    char *bytes;
    int capacity;
    int pending;
} pipe_end;

typedef struct {
    HANDLE process;
    HANDLE job;
    DWORD pid;
} child_process;

static void close_pipe(pipe_end *end) {
    if (!end) return;
    if (end->pipe != INVALID_HANDLE_VALUE) {
        if (end->pending) {
            DWORD ignored;
            CancelIoEx(end->pipe, &end->async);
            GetOverlappedResult(end->pipe, &end->async, &ignored, TRUE);
        }
        CloseHandle(end->pipe);
    }
    if (end->async.hEvent) CloseHandle(end->async.hEvent);
    free(end->bytes);
    free(end);
}

static pipe_end *open_pipe(HANDLE *child, int input) {
    static LONG sequence;
    WCHAR name[128];
    swprintf(name, 128, L"\\\\.\\pipe\\neta-%lu-%ld", GetCurrentProcessId(), InterlockedIncrement(&sequence));
    pipe_end *end = calloc(1, sizeof(*end));
    if (!end) return NULL;
    DWORD access = input ? PIPE_ACCESS_OUTBOUND : PIPE_ACCESS_INBOUND;
    end->pipe = CreateNamedPipeW(name, access | FILE_FLAG_OVERLAPPED | FILE_FLAG_FIRST_PIPE_INSTANCE,
            PIPE_TYPE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS, 1, 65536, 65536, 0, NULL);
    end->async.hEvent = CreateEventW(NULL, TRUE, FALSE, NULL);
    if (end->pipe == INVALID_HANDLE_VALUE || !end->async.hEvent) goto error;
    SECURITY_ATTRIBUTES security = {sizeof(security), NULL, TRUE};
    *child = CreateFileW(name, input ? GENERIC_READ : GENERIC_WRITE, 0, &security, OPEN_EXISTING, 0, NULL);
    if (*child != INVALID_HANDLE_VALUE) return end;
error:
    close_pipe(end);
    return NULL;
}

static WCHAR *wide(JNIEnv *env, jobjectArray args, int index) {
    jbyteArray item = (*env)->GetObjectArrayElement(env, args, index);
    jsize length = (*env)->GetArrayLength(env, item);
    WCHAR *text = calloc(2 + length / 2, sizeof(WCHAR));
    if (text) (*env)->GetByteArrayRegion(env, item, 0, length, (jbyte *)text);
    (*env)->DeleteLocalRef(env, item);
    return text;
}

JNIEXPORT void JNICALL ENTRY(start)(JNIEnv *env, jobject self, jobjectArray paths, jobjectArray command,
                                    jobjectArray environment, jboolean merge, jlongArray handles) {
    (void)self;
    (void)command;
    (void)environment;
    WCHAR *cwd = wide(env, paths, 0), *line = wide(env, paths, 1), *vars = wide(env, paths, 2);
    child_process *child = calloc(1, sizeof(*child));
    PROCESS_INFORMATION process = {0};
    STARTUPINFOEXW info = {0};
    info.StartupInfo.cb = sizeof(info);
    info.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    HANDLE inherited[3] = {0};
    pipe_end *input = open_pipe(&inherited[0], 1);
    pipe_end *output = open_pipe(&inherited[1], 0);
    pipe_end *error = merge ? NULL : open_pipe(&inherited[2], 0);
    DWORD code = 0;
    int initialized = 0;
    if (!child || !cwd || !line || !vars || !input || !output || (!merge && !error)) goto error;
    info.StartupInfo.hStdInput = inherited[0];
    info.StartupInfo.hStdOutput = inherited[1];
    info.StartupInfo.hStdError = inherited[merge ? 1 : 2];
    SIZE_T size = 0;
    InitializeProcThreadAttributeList(NULL, 1, 0, &size);
    info.lpAttributeList = malloc(size);
    if (!info.lpAttributeList || !InitializeProcThreadAttributeList(info.lpAttributeList, 1, 0, &size)) goto error;
    initialized = 1;
    if (!UpdateProcThreadAttribute(info.lpAttributeList, 0, PROC_THREAD_ATTRIBUTE_HANDLE_LIST, inherited,
            (merge ? 2 : 3) * sizeof(HANDLE), NULL, NULL)) goto error;
    child->job = CreateJobObjectW(NULL, NULL);
    if (!child->job || !CreateProcessW(NULL, line, NULL, NULL, TRUE, CREATE_NO_WINDOW | CREATE_UNICODE_ENVIRONMENT |
            CREATE_SUSPENDED | EXTENDED_STARTUPINFO_PRESENT, vars, *cwd ? cwd : NULL, &info.StartupInfo, &process)) goto error;
    child->process = process.hProcess;
    child->pid = process.dwProcessId;
    if (!AssignProcessToJobObject(child->job, child->process) || ResumeThread(process.hThread) == (DWORD)-1) goto error;
    jlong values[] = {child->pid, (jlong)input, (jlong)output, merge ? -1 : (jlong)error, -1, (jlong)child};
    (*env)->SetLongArrayRegion(env, handles, 0, 6, values);
    goto done;
error:
    code = GetLastError();
    if (process.hProcess) {
        TerminateProcess(process.hProcess, 1);
        CloseHandle(process.hProcess);
    }
    if (child && child->job) CloseHandle(child->job);
    free(child);
    close_pipe(input);
    close_pipe(output);
    close_pipe(error);
    fail(env, "CreateProcessW", (int)code);
done:
    if (process.hThread) CloseHandle(process.hThread);
    if (initialized) DeleteProcThreadAttributeList(info.lpAttributeList);
    free(info.lpAttributeList);
    for (int i = 0; i < 3; i++) if (inherited[i] && inherited[i] != INVALID_HANDLE_VALUE) CloseHandle(inherited[i]);
    free(cwd);
    free(line);
    free(vars);
}

static jint transfer(JNIEnv *env, pipe_end *end, jbyteArray bytes, int offset, int size, int write) {
    DWORD count;
    BOOL ok;
    if (end->pending) {
        ok = GetOverlappedResult(end->pipe, &end->async, &count, FALSE);
    } else {
        if (size > end->capacity) {
            char *buffer = realloc(end->bytes, size);
            if (!buffer) return fail(env, "Pipe buffer", ERROR_OUTOFMEMORY);
            end->capacity = size;
            end->bytes = buffer;
        }
        ResetEvent(end->async.hEvent);
        if (write) {
            (*env)->GetByteArrayRegion(env, bytes, offset, size, (jbyte *)end->bytes);
            ok = WriteFile(end->pipe, end->bytes, size, &count, &end->async);
        } else {
            ok = ReadFile(end->pipe, end->bytes, size, &count, &end->async);
        }
    }
    end->pending = 0;
    if (!ok) {
        DWORD error = GetLastError();
        if (error == ERROR_IO_PENDING || error == ERROR_IO_INCOMPLETE) {
            end->pending = 1;
            return AGAIN;
        }
        if (!write && (error == ERROR_BROKEN_PIPE || error == ERROR_NO_DATA)) return -1;
        return fail(env, "Process pipe", (int)error);
    }
    if (!write) (*env)->SetByteArrayRegion(env, bytes, 0, count, (jbyte *)end->bytes);
    return (jint)count;
}

JNIEXPORT jint JNICALL ENTRY(read)(JNIEnv *env, jobject self, jlong fd, jbyteArray bytes, jint size) {
    (void)self;
    return transfer(env, (pipe_end *)fd, bytes, 0, size, 0);
}

JNIEXPORT jint JNICALL ENTRY(write)(JNIEnv *env, jobject self, jlong fd, jbyteArray bytes, jint offset, jint size) {
    (void)self;
    return transfer(env, (pipe_end *)fd, bytes, offset, size, 1);
}

JNIEXPORT void JNICALL ENTRY(close)(JNIEnv *env, jobject self, jlong fd) {
    (void)env;
    (void)self;
    close_pipe((pipe_end *)fd);
}

JNIEXPORT jint JNICALL ENTRY(number)(JNIEnv *env, jobject self, jstring name) {
    (void)self;
    const char *item = (*env)->GetStringUTFChars(env, name, NULL);
    if (!item) return -1;
    int result = !strcmp("CHECK", item) ? 0 : !strcmp("KILL", item) ? 1 : -1;
    (*env)->ReleaseStringUTFChars(env, name, item);
    return result;
}

JNIEXPORT jboolean JNICALL ENTRY(member)(JNIEnv *env, jobject self, jlong handle, jlong pid) {
    (void)env;
    (void)self;
    HANDLE process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE, (DWORD)pid);
    BOOL member = FALSE;
    if (process) {
        IsProcessInJob(process, ((child_process *)handle)->job, &member);
        CloseHandle(process);
    }
    return member;
}

JNIEXPORT jboolean JNICALL ENTRY(signal)(JNIEnv *env, jobject self, jlong handle, jlong pid, jint signal) {
    (void)self;
    child_process *child = (child_process *)handle;
    if (signal < 0) return JNI_FALSE;
    if (!pid) {
        if (signal == 0) {
            JOBOBJECT_BASIC_ACCOUNTING_INFORMATION info;
            return QueryInformationJobObject(child->job, JobObjectBasicAccountingInformation, &info, sizeof(info), NULL) && info.ActiveProcesses;
        }
        if (TerminateJobObject(child->job, 1)) return JNI_TRUE;
        fail(env, "TerminateJobObject", (int)GetLastError());
        return JNI_FALSE;
    }
    HANDLE process = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE | (signal ? PROCESS_TERMINATE : 0), FALSE, (DWORD)pid);
    if (!process) return JNI_FALSE;
    BOOL member = FALSE;
    BOOL ok = IsProcessInJob(process, child->job, &member) && member && WaitForSingleObject(process, 0) == WAIT_TIMEOUT;
    if (ok && signal && !TerminateProcess(process, 1)) {
        fail(env, "TerminateProcess", (int)GetLastError());
        ok = FALSE;
    }
    CloseHandle(process);
    return ok;
}

JNIEXPORT jboolean JNICALL ENTRY(waitExit)(JNIEnv *env, jobject self, jlong handle, jintArray status, jboolean block) {
    (void)self;
    child_process *child = (child_process *)handle;
    DWORD code;
    if (WaitForSingleObject(child->process, block ? INFINITE : 0) != WAIT_OBJECT_0) return JNI_FALSE;
    if (!GetExitCodeProcess(child->process, &code)) return JNI_FALSE;
    jint result[] = {(jint)code, -1, -1};
    (*env)->SetIntArrayRegion(env, status, 0, 3, result);
    return JNI_TRUE;
}

JNIEXPORT void JNICALL ENTRY(release)(JNIEnv *env, jobject self, jlong handle) {
    (void)env;
    (void)self;
    child_process *child = (child_process *)handle;
    CloseHandle(child->process);
    CloseHandle(child->job);
    free(child);
}
