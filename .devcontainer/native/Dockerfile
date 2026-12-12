ARG BASE_IMAGE=mcr.microsoft.com/devcontainers/java:17-bookworm
FROM ${BASE_IMAGE}

RUN curl -fsSL --retry 3 https://ziglang.org/download/0.15.2/zig-x86_64-linux-0.15.2.tar.xz -o /tmp/zig.tar.xz \
    && echo '02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239  /tmp/zig.tar.xz' | sha256sum -c - \
    && mkdir -p /opt/zig \
    && tar -xJf /tmp/zig.tar.xz -C /opt/zig --strip-components=1 \
    && rm /tmp/zig.tar.xz

# The public SDK bundles Windows and Linux. Keep only the Linux NDK.
ARG INSTALL_OHOS=true
RUN set -eu; if [ "$INSTALL_OHOS" = true ]; then \
        curl -fsSL --retry 3 https://repo.huaweicloud.com/openharmony/os/5.0.0-Release/ohos-sdk-windows_linux-public.tar.gz -o /tmp/ohos.tar.gz; \
        echo 'f06a2a8ae38a3cf01c583557f5a4bb1e6e3626df975599aa71f4a59e9af70ecc  /tmp/ohos.tar.gz' | sha256sum -c -; \
        tar -xOzf /tmp/ohos.tar.gz 'linux/native-linux-x64-5.0.0.71-Release.zip' > /tmp/ndk.zip; \
        mkdir -p /opt/toolchains/ohos; \
        unzip -q /tmp/ndk.zip -d /opt/toolchains/ohos; \
        test -x /opt/toolchains/ohos/native/llvm/bin/clang; \
        test -f /opt/toolchains/ohos/native/build/cmake/ohos.toolchain.cmake; \
        rm /tmp/ohos.tar.gz /tmp/ndk.zip; \
    fi

WORKDIR /workspace
ENTRYPOINT ["/bin/sh", "/workspace/.devcontainer/native/build-udp.sh"]
