#!/bin/sh
# Cross-compile the JNI bridge against shared OpenSSL libraries kept outside the package.
set -eu

root="$PWD"
work="$root/build/native-openssl"
source_file="$root/neta-native/native-openssl/src/main/c/openssl_engine.c"
output="$work/libraries"
version=3.5.10
archive="openssl-$version.tar.gz"
checksum=809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03
targets="${1:-linux-x86_64-gnu,linux-arm64-gnu,linux-x86_64-musl,linux-arm64-musl,windows-x86_64,macos-x86_64,macos-arm64,ohos-arm64}"
jdk="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
ndk=/opt/toolchains/ohos/native
zig=/opt/zig/zig
jobs="${NETA_NATIVE_BUILD_JOBS:-4}"
target_jobs="${NETA_NATIVE_TARGET_JOBS:-4}"
vendor="$work/vendor"

mkdir -p "$vendor"
if [ ! -f "$vendor/$archive" ]; then
    curl -fsSL --retry 3 "https://github.com/openssl/openssl/releases/download/openssl-$version/$archive" -o "$vendor/$archive.part"
    printf '%s  %s\n' "$checksum" "$vendor/$archive.part" | sha256sum -c -
    mv "$vendor/$archive.part" "$vendor/$archive"
fi
printf '%s  %s\n' "$checksum" "$vendor/$archive" | sha256sum -c -
# Restore the complete source tree before starting parallel builds. Archive
# timestamps let make reuse existing objects even after re-extraction.
tar -xzf "$vendor/$archive" -C "$vendor"

staging="$(mktemp -d "$work/.libraries.XXXXXX")"
chmod 755 "$staging"
trap 'rm -rf "$staging"' EXIT

build_target() (
    label="$1"
    name=libneta_openssl.so
    link_flags="-shared -s -Wl,--version-script=$root/neta-native/native-openssl/src/main/c/exports.map"
    position_independent=-fPIC
    extra_flags=
    openssl_libraries="./libssl.so.3 ./libcrypto.so.3"
    archive_tool="$zig ar"
    ranlib_tool="$zig ranlib"
    set --

    case "$label" in
        linux-x86_64-*|linux-arm64-*)
            platform="${label#linux-}"
            architecture="${platform%-*}"
            libc="${platform##*-}"
            case "$architecture" in
                x86_64) configuration=linux-x86_64 ;;
                arm64) architecture=aarch64; configuration=linux-aarch64 ;;
            esac
            case "$libc" in
                gnu) libc=gnu.2.17 ;;
                musl) ;;
                *) echo "Unknown Linux libc: $libc" >&2; return 1 ;;
            esac
            compiler="$zig cc -target $architecture-linux-$libc"
            ;;
        windows-x86_64)
            configuration=mingw64
            compiler="$zig cc -target x86_64-windows-gnu"
            link_flags="-shared -s"
            position_independent=
            openssl_libraries="./libssl.dll.a ./libcrypto.dll.a"
            name=neta_openssl.dll
            set -- "RC=/bin/sh $root/.devcontainer/native/zig-windres.sh" "RCFLAGS=/:target x86_64"
            ;;
        macos-x86_64|macos-arm64)
            architecture="${label#macos-}"
            configuration="darwin64-$architecture-cc"
            [ "$architecture" != arm64 ] || architecture=aarch64
            compiler="$zig cc -target $architecture-macos.11.0"
            # Zig's Darwin headers do not include CommonCrypto. OpenSSL can use getentropy.
            extra_flags="-DOPENSSL_NO_APPLE_CRYPTO_RANDOM"
            link_flags="-dynamiclib -Wl,-rpath,@loader_path -Wl,-rpath,/opt/homebrew/opt/openssl@3/lib -Wl,-rpath,/usr/local/opt/openssl@3/lib"
            openssl_libraries="./libssl.3.dylib ./libcrypto.3.dylib"
            name=libneta_openssl.dylib
            set -- libdir=@rpath
            ;;
        ohos-arm64)
            llvm="$ndk/llvm/bin"
            if [ ! -x "$llvm/clang" ]; then
                echo "Missing the OHOS native SDK under $ndk" >&2
                return 1
            fi
            configuration=linux-aarch64
            compiler="$llvm/clang --target=aarch64-linux-ohos --sysroot=$ndk/sysroot"
            archive_tool="$llvm/llvm-ar"
            ranlib_tool="$llvm/llvm-ranlib"
            ;;
        *) echo "Unknown OpenSSL target: $label" >&2; return 1 ;;
    esac

    mkdir -p "$work/shared/$version/$label" "$staging/$label"
    cd "$work/shared/$version/$label"
    # Configure creates the object directories. A cleanup can remove directories
    # named "objects" while leaving the generated Makefile in place.
    if [ ! -f Makefile ] || [ ! -f configdata.pm ] || [ ! -d crypto/objects ]; then
        CC="$compiler" AR="$archive_tool" RANLIB="$ranlib_tool" \
            "$vendor/openssl-$version/Configure" "$configuration" shared no-tests no-apps no-docs no-module no-asm $position_independent $extra_flags
    fi
    # Bind-mounted files can appear a few seconds ahead of the container clock.
    if [ configdata.pm -nt Makefile ]; then
        touch -r configdata.pm Makefile
    fi
    make -j"$jobs" "$@" build_libs
    $compiler -std=c11 -O2 -Wall -Wextra -Werror -fvisibility=hidden $position_independent $link_flags \
        -I"$jdk/include" -I"$jdk/include/linux" -Iinclude -I"$vendor/openssl-$version/include" \
        "$source_file" $openssl_libraries -o "$staging/$label/$name"
    rm -f "$staging/$label/openssl_engine.lib"
)

old_ifs="$IFS"
IFS=,
set -- $targets
IFS="$old_ifs"
pending=
running=0
failed=0
for target in "$@"; do
    echo "Building OpenSSL JNI for $target"
    build_target "$target" >"$staging/$target.log" 2>&1 &
    pending="$pending $!"
    running=$((running + 1))
    if [ "$running" -ge "$target_jobs" ]; then
        for pid in $pending; do
            wait "$pid" || failed=1
        done
        pending=
        running=0
    fi
done
for pid in $pending; do
    wait "$pid" || failed=1
done
if [ "$failed" -ne 0 ]; then
    for log in "$staging"/*.log; do
        tail -n 25 "$log"
    done
    exit 1
fi
rm -f "$staging"/*.log

cp "$vendor/openssl-$version/LICENSE.txt" "$staging/LICENSE-OpenSSL.txt"
rm -rf "$output"
mv "$staging" "$output"
