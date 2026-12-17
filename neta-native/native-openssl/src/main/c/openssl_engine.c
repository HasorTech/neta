/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#ifdef _WIN32
#define JNIEXPORT __declspec(dllexport)
#endif
#include <jni.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#ifndef _WIN32
#include <sys/time.h>
#endif
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

typedef struct {
    SSL *ssl;
    JavaVM *vm;
    jweak owner;
    jmethodID trust;
    jmethodID select_alpn;
    jmethodID accept_sni;
    jmethodID log_key_update;
    jint sent_key_updates;
    jint received_key_updates;
} engine;

JNIEXPORT jstring JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_runtimeVersion(
        JNIEnv *env, jclass type, jint expected_abi) {
    (void)type;
    if (expected_abi != 5 || OPENSSL_version_major() != 3
            || OPENSSL_init_ssl(0, NULL) != 1) {
        return NULL;
    }
    return (*env)->NewStringUTF(env, OpenSSL_version(OPENSSL_VERSION));
}

// Each BIO owns its own FIFO. SSL and the JNI bridge access it under the engine lock.
typedef struct datagram {
    struct datagram *next;
    int length;
    unsigned char bytes[];
} datagram;

typedef struct {
    datagram *head;
    datagram *tail;
} datagram_queue;

static int datagram_create(BIO *bio) {
    datagram_queue *queue = OPENSSL_zalloc(sizeof(*queue));
    if (queue == NULL) {
        return 0;
    }
    BIO_set_data(bio, queue);
    BIO_set_init(bio, 1);
    return 1;
}

static int datagram_destroy(BIO *bio) {
    datagram_queue *queue = BIO_get_data(bio);
    while (queue->head != NULL) {
        datagram *packet = queue->head;
        queue->head = packet->next;
        OPENSSL_free(packet);
    }
    OPENSSL_free(queue);
    return 1;
}

static int datagram_write(BIO *bio, const char *data, int length) {
    BIO_clear_retry_flags(bio);
    if (length <= 0) {
        return 0;
    }
    datagram *packet = OPENSSL_malloc(sizeof(*packet) + (size_t)length);
    if (packet == NULL) {
        return -1;
    }
    packet->next = NULL;
    packet->length = length;
    memcpy(packet->bytes, data, length);

    datagram_queue *queue = BIO_get_data(bio);
    if (queue->tail == NULL) {
        queue->head = packet;
    } else {
        queue->tail->next = packet;
    }
    queue->tail = packet;
    return length;
}

static int datagram_read(BIO *bio, char *data, int capacity) {
    BIO_clear_retry_flags(bio);
    datagram_queue *queue = BIO_get_data(bio);
    datagram *packet = queue->head;
    if (packet == NULL) {
        BIO_set_retry_read(bio);
        return -1;
    }
    if (capacity <= 0) {
        return 0;
    }

    // Match UDP truncation: a short read never turns the tail into another packet.
    int length = packet->length < capacity ? packet->length : capacity;
    memcpy(data, packet->bytes, length);
    queue->head = packet->next;
    if (queue->head == NULL) {
        queue->tail = NULL;
    }
    OPENSSL_free(packet);
    return length;
}

static long datagram_ctrl(BIO *bio, int command, long number, void *pointer) {
    (void)number;
    (void)pointer;
    datagram_queue *queue = BIO_get_data(bio);
    switch (command) {
        case BIO_CTRL_PENDING:
            // wrap() checks capacity for exactly one packet before draining it.
            return queue->head == NULL ? 0 : queue->head->length;
        case BIO_CTRL_FLUSH:
            return 1;
        default:
            // The engine sets a fixed MTU and Neta schedules the DTLS timers.
            return 0;
    }
}

// Only the immutable callback table is shared across engines.
static CRYPTO_ONCE datagram_once = CRYPTO_ONCE_STATIC_INIT;
static BIO_METHOD *datagram_method;

static void init_datagram_method(void) {
    int index = BIO_get_new_index();
    if (index < 0) {
        return;
    }
    BIO_METHOD *method = BIO_meth_new(index | BIO_TYPE_SOURCE_SINK, "Neta DTLS datagram queue");
    if (method == NULL || !BIO_meth_set_create(method, datagram_create)
            || !BIO_meth_set_destroy(method, datagram_destroy)
            || !BIO_meth_set_write(method, datagram_write)
            || !BIO_meth_set_read(method, datagram_read)
            || !BIO_meth_set_ctrl(method, datagram_ctrl)) {
        BIO_meth_free(method);
        return;
    }
    datagram_method = method;
}

JNIEXPORT void JNICALL JNI_OnUnload(JavaVM *vm, void *reserved) {
    (void)vm;
    (void)reserved;
    BIO_meth_free(datagram_method);
}

static engine *from_handle(jlong handle) {
    return (engine *)(intptr_t)handle;
}

static void fail(JNIEnv *env, const char *operation) {
    unsigned long code = ERR_peek_last_error();
    if (!(*env)->ExceptionCheck(env)) {
        char detail[256] = "OpenSSL rejected the operation";
        char message[384];
        if (code != 0) {
            ERR_error_string_n(code, detail, sizeof(detail));
        }
        snprintf(message, sizeof(message), "%s: %s", operation, detail);
        jclass exception = (*env)->FindClass(env, "javax/net/ssl/SSLException");
        if (exception != NULL) {
            (*env)->ThrowNew(env, exception, message);
        }
    }
    ERR_clear_error();
}

static void release(JNIEnv *env, engine *state) {
    if (state == NULL) {
        return;
    }
    SSL_free(state->ssl);
    if (state->owner != NULL) {
        (*env)->DeleteWeakGlobalRef(env, state->owner);
    }
    OPENSSL_free(state);
}

static jbyteArray to_bytes(JNIEnv *env, const unsigned char *value, int size) {
    jbyteArray data = (*env)->NewByteArray(env, size);
    if (data != NULL && size > 0) {
        (*env)->SetByteArrayRegion(env, data, 0, size, (const jbyte *)value);
    }
    return data;
}

static jobjectArray chain_to_der(JNIEnv *env, X509 *leaf, STACK_OF(X509) *chain) {
    int size = sk_X509_num(chain);
    if (size < 0) {
        size = 0;
    }
    int first = size > 0 && sk_X509_value(chain, 0) == leaf ? 1 : 0;
    jclass bytes = (*env)->FindClass(env, "[B");
    if (bytes == NULL) {
        return NULL;
    }
    jobjectArray encoded = (*env)->NewObjectArray(env, leaf == NULL ? 0 : 1 + size - first, bytes, NULL);
    if (encoded == NULL || leaf == NULL) {
        return encoded;
    }
    for (int i = 0; i < 1 + size - first; i++) {
        X509 *cert = i == 0 ? leaf : sk_X509_value(chain, i + first - 1);
        unsigned char *der = NULL;
        int length = i2d_X509(cert, &der);
        if (length <= 0) {
            fail(env, "Encode peer certificate");
            return NULL;
        }
        jbyteArray entry = to_bytes(env, der, length);
        OPENSSL_free(der);
        if (entry == NULL) {
            return NULL;
        }
        (*env)->SetObjectArrayElement(env, encoded, i, entry);
        (*env)->DeleteLocalRef(env, entry);
        if ((*env)->ExceptionCheck(env)) {
            return NULL;
        }
    }
    return encoded;
}

static void track_key_update(int outbound, int version, int content_type,
                             const void *message, size_t length, SSL *ssl, void *argument) {
    (void)ssl;
    if (version != TLS1_3_VERSION || content_type != SSL3_RT_HANDSHAKE || length != 5) {
        return;
    }
    const unsigned char *bytes = message;
    if (bytes[0] != SSL3_MT_KEY_UPDATE || bytes[4] > SSL_KEY_UPDATE_REQUESTED) {
        return;
    }

    engine *state = argument;
    if (outbound) {
        state->sent_key_updates++;
    } else {
        state->received_key_updates++;
    }
}

static int verify_peer(X509_STORE_CTX *store, void *argument) {
    engine *state = argument;
    JNIEnv *env = NULL;
    if ((*state->vm)->GetEnv(state->vm, (void **)&env, JNI_VERSION_1_8) != JNI_OK) {
        return 0;
    }
    jobject owner = (*env)->NewLocalRef(env, state->owner);
    if (owner == NULL) {
        return 0;
    }

    X509 *leaf = X509_STORE_CTX_get0_cert(store);
    jobjectArray chain = chain_to_der(env, leaf, X509_STORE_CTX_get0_untrusted(store));
    if (chain != NULL) {
        const SSL_CIPHER *cipher = SSL_get_pending_cipher(state->ssl);
        jboolean needs_encryption = cipher != NULL && SSL_CIPHER_get_kx_nid(cipher) == NID_kx_rsa;
        (*env)->CallVoidMethod(env, owner, state->trust, chain, needs_encryption);
        (*env)->DeleteLocalRef(env, chain);
    }
    (*env)->DeleteLocalRef(env, owner);
    if (chain == NULL || (*env)->ExceptionCheck(env)) {
        X509_STORE_CTX_set_error(store, X509_V_ERR_APPLICATION_VERIFICATION);
        return 0;
    }
    return 1;
}

static int check_sni(SSL *ssl, int *alert, void *argument) {
    engine *state = argument;
    const char *name = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
    if (name == NULL) {
        return SSL_TLSEXT_ERR_NOACK;
    }
    for (const unsigned char *ch = (const unsigned char *)name; *ch != 0; ch++) {
        if (*ch <= 0x20 || *ch >= 0x7f) {
            *alert = SSL_AD_UNRECOGNIZED_NAME;
            return SSL_TLSEXT_ERR_ALERT_FATAL;
        }
    }
    JNIEnv *env = NULL;
    if ((*state->vm)->GetEnv(state->vm, (void **)&env, JNI_VERSION_1_8) != JNI_OK) {
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    }
    jobject owner = (*env)->NewLocalRef(env, state->owner);
    jstring host = owner == NULL ? NULL : (*env)->NewStringUTF(env, name);
    jboolean accepted = host != NULL && (*env)->CallBooleanMethod(env, owner, state->accept_sni, host);
    if (host != NULL) {
        (*env)->DeleteLocalRef(env, host);
    }
    if (owner != NULL) {
        (*env)->DeleteLocalRef(env, owner);
    }
    if (!accepted || (*env)->ExceptionCheck(env)) {
        *alert = SSL_AD_UNRECOGNIZED_NAME;
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    }
    return SSL_TLSEXT_ERR_OK;
}

static int select_alpn(SSL *ssl, const unsigned char **out, unsigned char *out_len,
                       const unsigned char *offered, unsigned int length, void *argument) {
    (void)ssl;
    engine *state = argument;
    JNIEnv *env = NULL;
    if ((*state->vm)->GetEnv(state->vm, (void **)&env, JNI_VERSION_1_8) != JNI_OK) {
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    }
    jobject owner = (*env)->NewLocalRef(env, state->owner);
    jbyteArray data = owner == NULL ? NULL : to_bytes(env, offered, (int)length);
    jint index = data == NULL ? -1 : (*env)->CallIntMethod(env, owner, state->select_alpn, data);
    if (data != NULL) {
        (*env)->DeleteLocalRef(env, data);
    }
    if (owner != NULL) {
        (*env)->DeleteLocalRef(env, owner);
    }
    if ((*env)->ExceptionCheck(env)) {
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    }
    if (index < 0) {
        return index == -1 ? SSL_TLSEXT_ERR_NOACK : SSL_TLSEXT_ERR_ALERT_FATAL;
    }

    unsigned int offset = (unsigned int)index;
    if (offset >= length || offered[offset] == 0 || offered[offset] >= length - offset) {
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    }
    *out_len = offered[offset];
    *out = offered + offset + 1;
    return SSL_TLSEXT_ERR_OK;
}

static int apply_string(JNIEnv *env, jstring value, SSL *ssl, int (*apply)(SSL *, const char *)) {
    if (value == NULL) {
        return 1;
    }
    const char *chars = (*env)->GetStringUTFChars(env, value, NULL);
    if (chars == NULL) {
        return 0;
    }
    int result = apply(ssl, chars);
    (*env)->ReleaseStringUTFChars(env, value, chars);
    return result;
}

static int set_sni(SSL *ssl, const char *host) {
    return SSL_set_tlsext_host_name(ssl, host) == 1;
}

JNIEXPORT jlong JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_create(
        JNIEnv *env, jclass cls, jobject owner, jboolean client, jboolean datagram, jint versions, jint client_auth,
        jstring legacy_ciphers, jstring tls13_ciphers, jstring sni, jbyteArray alpn) {
    (void)cls;
    ERR_clear_error();
    engine *state = OPENSSL_zalloc(sizeof(*state));
    SSL_CTX *context = SSL_CTX_new(datagram ? DTLS_method() : TLS_method());
    BIO *receive = NULL;
    BIO *send = NULL;
    if (state == NULL || context == NULL || (*env)->GetJavaVM(env, &state->vm) != JNI_OK) {
        goto error;
    }

    jclass type = (*env)->GetObjectClass(env, owner);
    if (type == NULL) {
        goto error;
    }
    state->owner = (*env)->NewWeakGlobalRef(env, owner);
    state->trust = (*env)->GetMethodID(env, type, "verifyPeer", "([[BZ)V");
    if (state->trust == NULL) {
        goto error;
    }
    state->select_alpn = (*env)->GetMethodID(env, type, "selectAlpn", "([B)I");
    if (state->owner == NULL || state->select_alpn == NULL) {
        goto error;
    }
    state->accept_sni = (*env)->GetMethodID(env, type, "acceptSni", "(Ljava/lang/String;)Z");
    if (state->accept_sni == NULL) {
        goto error;
    }
    state->log_key_update = (*env)->GetMethodID(env, type, "logKeyUpdate", "(II)V");
    if (state->log_key_update == NULL) {
        goto error;
    }

    SSL_CTX_set_tlsext_servername_callback(context, check_sni);
    SSL_CTX_set_tlsext_servername_arg(context, state);
    SSL_CTX_set_cert_verify_callback(context, verify_peer, state);
    SSL_CTX_set_alpn_select_cb(context, select_alpn, state);
    if (!datagram && (versions & 2)) {
        SSL_CTX_set_msg_callback(context, track_key_update);
        SSL_CTX_set_msg_callback_arg(context, state);
    }
    SSL_CTX_set_verify(context, client || client_auth != 0
            ? SSL_VERIFY_PEER | (client_auth == 2 ? SSL_VERIFY_FAIL_IF_NO_PEER_CERT : 0) : SSL_VERIFY_NONE, NULL);

    state->ssl = SSL_new(context);
    if (state->ssl == NULL) {
        goto error;
    }
    SSL_CTX_free(context);
    context = NULL;
    SSL *ssl = state->ssl;

    int minimum = datagram ? DTLS1_2_VERSION : (versions & 1 ? TLS1_2_VERSION : TLS1_3_VERSION);
    int maximum = datagram ? DTLS1_2_VERSION : (versions & 2 ? TLS1_3_VERSION : TLS1_2_VERSION);
    if (!SSL_set_min_proto_version(ssl, minimum) || !SSL_set_max_proto_version(ssl, maximum)) {
        goto error;
    }
    if (!apply_string(env, legacy_ciphers, ssl, SSL_set_cipher_list)
            || !apply_string(env, tls13_ciphers, ssl, SSL_set_ciphersuites)
            || !apply_string(env, sni, ssl, set_sni)) {
        goto error;
    }

    if (client) {
        SSL_set_connect_state(ssl);
        if (alpn != NULL) {
            jbyte *bytes = (*env)->GetByteArrayElements(env, alpn, NULL);
            if (bytes == NULL) {
                goto error;
            }
            int ok = SSL_set_alpn_protos(ssl, (const unsigned char *)bytes, (unsigned int)(*env)->GetArrayLength(env, alpn));
            (*env)->ReleaseByteArrayElements(env, alpn, bytes, JNI_ABORT);
            if (ok != 0) {
                goto error;
            }
        }
    } else {
        SSL_set_accept_state(ssl);
        SSL_set_options(ssl, SSL_OP_ALLOW_CLIENT_RENEGOTIATION | SSL_OP_NO_SESSION_RESUMPTION_ON_RENEGOTIATION);
    }

    if (datagram && (!CRYPTO_THREAD_run_once(&datagram_once, init_datagram_method) || datagram_method == NULL)) {
        goto error;
    }
    const BIO_METHOD *method = datagram ? datagram_method : BIO_s_mem();
    receive = BIO_new(method);
    send = BIO_new(method);
    if (receive == NULL || send == NULL) {
        goto error;
    }
    SSL_set_bio(ssl, receive, send);
    receive = NULL;
    send = NULL;
    if (datagram) {
        SSL_set_options(ssl, SSL_OP_NO_QUERY_MTU);
        if (!SSL_set_mtu(ssl, 1200)) {
            goto error;
        }
    }
    return (jlong)(intptr_t)state;

error:
    fail(env, "Configure OpenSSL connection");
    BIO_free(receive);
    BIO_free(send);
    SSL_CTX_free(context);
    release(env, state);
    return 0;
}

JNIEXPORT void JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_release(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)cls;
    release(env, from_handle(handle));
}

JNIEXPORT void JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_setIdentity(
        JNIEnv *env, jclass cls, jlong handle, jobjectArray chain, jbyteArray private_key) {
    (void)cls;
    ERR_clear_error();
    SSL *ssl = from_handle(handle)->ssl;
    SSL_clear_chain_certs(ssl);
    for (int i = 0; i < (*env)->GetArrayLength(env, chain); i++) {
        jbyteArray entry = (*env)->GetObjectArrayElement(env, chain, i);
        jbyte *value = entry == NULL ? NULL : (*env)->GetByteArrayElements(env, entry, NULL);
        if (value == NULL) {
            fail(env, "Read local certificate");
            return;
        }
        const unsigned char *der = (const unsigned char *)value;
        X509 *cert = d2i_X509(NULL, &der, (*env)->GetArrayLength(env, entry));
        (*env)->ReleaseByteArrayElements(env, entry, value, JNI_ABORT);
        (*env)->DeleteLocalRef(env, entry);
        int installed = cert != NULL && (i == 0 ? SSL_use_certificate(ssl, cert) : SSL_add1_chain_cert(ssl, cert));
        X509_free(cert);
        if (!installed) {
            fail(env, "Load local certificate");
            return;
        }
    }

    jbyte *key = (*env)->GetByteArrayElements(env, private_key, NULL);
    if (key == NULL) {
        return;
    }
    const unsigned char *der = (const unsigned char *)key;
    EVP_PKEY *decoded = d2i_AutoPrivateKey(NULL, &der, (*env)->GetArrayLength(env, private_key));
    (*env)->ReleaseByteArrayElements(env, private_key, key, JNI_ABORT);
    int installed = decoded != NULL && SSL_use_PrivateKey(ssl, decoded) && SSL_check_private_key(ssl);
    EVP_PKEY_free(decoded);
    if (!installed) {
        fail(env, "Load local private key");
    }
}

/* Native progress codes consumed by the SSLEngine adapter. Positive values are byte counts. */
enum { WANT_READ = -1, WANT_WRITE = -2, CLOSED = -3, FAILED = -4 };

static jint result(JNIEnv *env, SSL *ssl, int value, const char *operation) {
    if (value > 0) {
        return value;
    }
    int error = SSL_get_error(ssl, value);
    switch (error) {
        case SSL_ERROR_WANT_READ: return WANT_READ;
        case SSL_ERROR_WANT_WRITE: return WANT_WRITE;
        case SSL_ERROR_ZERO_RETURN: return CLOSED;
        default: fail(env, operation); return FAILED;
    }
}

/* A message callback can run before OpenSSL accepts the message. Report outside the callback. */
static jint report_key_updates(JNIEnv *env, engine *state, jint status) {
    jint sent = state->sent_key_updates;
    jint received = state->received_key_updates;
    if (sent == 0 && received == 0) {
        return status;
    }

    state->sent_key_updates = 0;
    state->received_key_updates = 0;
    if (status != FAILED && !(*env)->ExceptionCheck(env)) {
        jobject owner = (*env)->NewLocalRef(env, state->owner);
        if (owner != NULL) {
            (*env)->CallVoidMethod(env, owner, state->log_key_update, sent, received);
            (*env)->DeleteLocalRef(env, owner);
        }
    }
    return status;
}

JNIEXPORT jint JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_handshake(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)cls;
    ERR_clear_error();
    engine *state = from_handle(handle);
    SSL *ssl = state->ssl;
    return report_key_updates(env, state, result(env, ssl, SSL_do_handshake(ssl), "OpenSSL handshake"));
}

JNIEXPORT void JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_renegotiate(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)cls;
    ERR_clear_error();
    SSL *ssl = from_handle(handle)->ssl;
    if (!SSL_get_secure_renegotiation_support(ssl) || SSL_renegotiate(ssl) != 1) {
        fail(env, "Start secure renegotiation");
    }
}

JNIEXPORT void JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_updateKeys(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)cls;
    ERR_clear_error();
    if (SSL_key_update(from_handle(handle)->ssl, SSL_KEY_UPDATE_NOT_REQUESTED) != 1) {
        fail(env, "Schedule TLS 1.3 KeyUpdate");
    }
}

JNIEXPORT jint JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_shutdown(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)cls;
    ERR_clear_error();
    engine *state = from_handle(handle);
    SSL *ssl = state->ssl;
    int value = SSL_shutdown(ssl);
    return report_key_updates(env, state, value >= 0 ? value : result(env, ssl, value, "OpenSSL shutdown"));
}

JNIEXPORT jint JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_state(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)env;
    (void)cls;
    SSL *ssl = from_handle(handle)->ssl;
    return (SSL_is_init_finished(ssl) && !SSL_renegotiate_pending(ssl) ? 1 : 0)
            | (SSL_get_shutdown(ssl) & SSL_RECEIVED_SHUTDOWN ? 2 : 0)
            | (SSL_get_shutdown(ssl) & SSL_SENT_SHUTDOWN ? 4 : 0);
}

JNIEXPORT jint JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_pendingOutput(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)env;
    (void)cls;
    size_t pending = BIO_ctrl_pending(SSL_get_wbio(from_handle(handle)->ssl));
    return pending > INT_MAX ? INT_MAX : (jint)pending;
}

static unsigned char *buffer_address(JNIEnv *env, jobject buffer, jint offset, jint length) {
    unsigned char *data = (*env)->GetDirectBufferAddress(env, buffer);
    if (data == NULL || offset < 0 || length < 0 || (jlong)offset + length > (*env)->GetDirectBufferCapacity(env, buffer)) {
        fail(env, "Invalid OpenSSL direct buffer range");
        return NULL;
    }
    return data + offset;
}

JNIEXPORT jint JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_transfer(
        JNIEnv *env, jclass cls, jlong handle, jint operation, jobject buffer, jint offset, jint length) {
    (void)cls;
    if (length == 0) {
        return 0;
    }
    ERR_clear_error();
    unsigned char *data = buffer_address(env, buffer, offset, length);
    if (data == NULL) {
        return FAILED;
    }
    engine *state = from_handle(handle);
    SSL *ssl = state->ssl;
    int count;
    switch (operation) {
        case 0:
            count = BIO_write(SSL_get_rbio(ssl), data, length);
            if (count != length) {
                fail(env, "Queue encrypted input");
                return FAILED;
            }
            return count;
        case 1:
            count = BIO_read(SSL_get_wbio(ssl), data, length);
            if (count < 0) {
                fail(env, "Drain encrypted output");
                return FAILED;
            }
            return count;
        case 2:
            return report_key_updates(env, state, result(env, ssl, SSL_read(ssl, data, length), "Decrypt TLS application data"));
        case 3:
            return report_key_updates(env, state, result(env, ssl, SSL_write(ssl, data, length), "Encrypt TLS application data"));
        default:
            fail(env, "Unknown OpenSSL buffer operation");
            return FAILED;
    }
}

JNIEXPORT jlong JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_timeoutNanos(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)env;
    (void)cls;
    struct timeval timeout;
    if (!DTLSv1_get_timeout(from_handle(handle)->ssl, &timeout)) {
        return -1;
    }
    return (jlong)timeout.tv_sec * 1000000000 + (jlong)timeout.tv_usec * 1000;
}

JNIEXPORT void JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_handleTimeout(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)cls;
    ERR_clear_error();
    if (DTLSv1_handle_timeout(from_handle(handle)->ssl) < 0) {
        fail(env, "DTLS retransmission");
    }
}

JNIEXPORT jstring JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_sessionValue(
        JNIEnv *env, jclass cls, jlong handle, jint field) {
    (void)cls;
    SSL *ssl = from_handle(handle)->ssl;
    const char *text = NULL;
    if (field == 0) {
        text = SSL_get_version(ssl);
    } else if (field == 1) {
        const SSL_CIPHER *cipher = SSL_get_current_cipher(ssl);
        text = cipher == NULL ? NULL : SSL_CIPHER_standard_name(cipher);
    } else if (field == 2) {
        text = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name);
    }
    return text == NULL ? NULL : (*env)->NewStringUTF(env, text);
}

JNIEXPORT jbyteArray JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_applicationProtocol(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)cls;
    const unsigned char *value;
    unsigned int length;
    SSL_get0_alpn_selected(from_handle(handle)->ssl, &value, &length);
    return to_bytes(env, value, (int)length);
}

JNIEXPORT jobjectArray JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_peerCertificates(
        JNIEnv *env, jclass cls, jlong handle) {
    (void)cls;
    SSL *ssl = from_handle(handle)->ssl;
    return chain_to_der(env, SSL_get0_peer_certificate(ssl), SSL_get_peer_cert_chain(ssl));
}

JNIEXPORT jstring JNICALL Java_net_hasor_neta_internal_natives_openssl_OpenSslNative_cipherName(
        JNIEnv *env, jclass cls, jstring standard_name) {
    (void)cls;
    const char *chars = (*env)->GetStringUTFChars(env, standard_name, NULL);
    if (chars == NULL) {
        return NULL;
    }
    const char *native_name = OPENSSL_cipher_name(chars);
    (*env)->ReleaseStringUTFChars(env, standard_name, chars);
    if (native_name == NULL || strcmp(native_name, "(NONE)") == 0) {
        return NULL;
    }
    return (*env)->NewStringUTF(env, native_name);
}
