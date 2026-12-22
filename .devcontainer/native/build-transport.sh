#!/bin/sh
# Build all requested socket and process libraries in the same Linux container.
set -eu

module=$2
source_file=neta-native/native-$module/src/main/c/$module.c
[ "$module" != udp ] || source_file=neta-native/native-udp/src/main/c/udp_packet_info.c
output=build/native-$module/libraries
mkdir -p "$(dirname "$output")"
staging="$(mktemp -d "$(dirname "$output")/.libraries.XXXXXX")"
chmod 755 "$staging"
trap 'rm -rf "$staging"' EXIT
jdk_home="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
toolchains=/opt/toolchains
targets="${1:-linux-x86_64-gnu,linux-arm64-gnu,linux-x86_64-musl,linux-arm64-musl,windows-x86_64,macos-x86_64,macos-arm64,ohos-arm64}"

require_file() {
    if [ ! -r "$1" ]; then
        echo "Missing toolchain file: $1" >&2
        exit 1
    fi
}

build() {
    "$@" -std=c11 -O2 -Wall -Wextra -Werror -fvisibility=hidden \
        -I"$jdk_home/include" -I"$jni_headers" "$source_file" -o "$destination/$library" ${socket_libs:-}
}

old_ifs="$IFS"
IFS=,
set -- $targets
IFS="$old_ifs"
for target in "$@"; do
    destination="$staging/$target"
    socket_libs=
    jni_headers="$jdk_home/include/linux"
    library=libneta_${module}.so
    case "$target" in
        linux-x86_64-*|linux-arm64-*)
            linux_target="${target#linux-}"
            architecture="${linux_target%-*}"
            abi="${linux_target##*-}"
            [ "$architecture" != arm64 ] || architecture=aarch64
            case "$abi" in
                gnu) abi=gnu.2.17 ;;
                # Zig's musl headers compare size_t and ptrdiff_t in CMSG_NXTHDR.
                musl) socket_libs=-Wno-sign-compare ;;
                *) echo "Unknown Linux libc: $abi" >&2; exit 1 ;;
            esac
            mkdir -p "$destination"
            build /opt/zig/zig cc -target "$architecture-linux-$abi" -shared -fPIC
            ;;
        windows-x86_64)
            library=neta_${module}.dll
            mkdir -p "$destination"
            socket_libs=-lws2_32
            build /opt/zig/zig cc -target x86_64-windows-gnu -shared -s
            rm -f "$destination"/*.lib
            ;;
        macos-x86_64|macos-arm64)
            architecture="${target#macos-}"
            [ "$architecture" != arm64 ] || architecture=aarch64
            library=libneta_${module}.dylib
            mkdir -p "$destination"
            build /opt/zig/zig cc -target "$architecture-macos.11.0" -dynamiclib -fPIC
            ;;
        ohos-arm64)
            ndk="$toolchains/ohos/native"
            if [ "$module" != udp ]; then
                mkdir -p "$destination"
                build "$ndk/llvm/bin/clang" --target=aarch64-linux-ohos "--sysroot=$ndk/sysroot" -shared -fPIC
                continue
            fi
            toolchain="$ndk/build/cmake/ohos.toolchain.cmake"
            require_file "$toolchain"
            "$ndk/build-tools/cmake/bin/cmake" -G Ninja -S neta-native/native-udp -B "$staging/.ohos" \
                -DCMAKE_BUILD_TYPE=Release "-DCMAKE_TOOLCHAIN_FILE=$toolchain" -DOHOS_ARCH=arm64-v8a -DOHOS_PLATFORM=OHOS \
                "-DCMAKE_MAKE_PROGRAM=$ndk/build-tools/cmake/bin/ninja" "-DNETA_JNI_INCLUDE=$jdk_home/include" \
                "-DNETA_JNI_PLATFORM_INCLUDE=$jni_headers" "-DCMAKE_LIBRARY_OUTPUT_DIRECTORY=$PWD/$destination"
            "$ndk/build-tools/cmake/bin/cmake" --build "$staging/.ohos"
            rm -rf "$staging/.ohos"
            ;;
        *)
            echo "Unknown native $module target: $target" >&2
            exit 1
            ;;
    esac
done

rm -rf "$output"
mv "$staging" "$output"
