# Sourced by build.sh. Compile outside the Java build and refresh only selected targets.
build_native() {
    local script library targets sdk source image previous='' base install_ohos
    local -a mounts
    base=$(read_publish_property udpNativeBaseImage)
    base=${base:-mcr.microsoft.com/devcontainers/java:17-bookworm}
    for library in openssl udp unix process; do
        source=$(read_publish_property "${library}NativeLibraries")
        if [[ -n "$source" ]]; then
            [[ -d "$source" ]] || { echo "Missing native libraries: $source" >&2; return 1; }
            continue
        fi
        targets=$(read_publish_property "${library}NativeTargets")
        sdk=$(read_publish_property "${library}NativeToolchains")
        sdk=${sdk:-$(read_publish_property udpNativeToolchains)}
        image=bookworm-base
        install_ohos=false
        mounts=()
        if [[ -z "$targets" || ",$targets," == *,ohos-arm64,* ]]; then
            if [[ -n "$sdk" ]]; then
                mounts+=(--mount "type=bind,source=$(cd "$sdk/ohos/native" && pwd),target=/opt/toolchains/ohos/native,readonly")
            else
                image=bookworm
                install_ohos=true
            fi
        fi
        if [[ "$image" != "$previous" ]]; then
            docker build --platform linux/amd64 -t "neta-native-build:$image" \
                --build-arg "BASE_IMAGE=$base" --build-arg "INSTALL_OHOS=$install_ohos" .devcontainer/native
            previous=$image
        fi
        script=$library
        if [[ "$library" == unix || "$library" == process ]]; then
            script=transport
        fi
        docker run --rm --platform linux/amd64 --user "$(id -u):$(id -g)" -e ZIG_GLOBAL_CACHE_DIR=/tmp/zig-cache \
            --mount "type=bind,source=$PWD,target=/workspace" "${mounts[@]}" --entrypoint /bin/sh \
            "neta-native-build:$image" "/workspace/.devcontainer/native/build-$script.sh" "$targets" "$library"
    done

    local file resources destination
    for library in openssl udp unix process; do
        source=$(read_publish_property "${library}NativeLibraries")
        source=${source:-build/native-$library/libraries}
        resources="neta-native/native-$library/src/main/resources"
        local files=("$source"/*/libneta_"$library".so "$source"/*/libneta_"$library".dylib "$source"/*/neta_"$library".dll)
        local count=0
        for file in "${files[@]}"; do
            [[ -s "$file" ]] || continue
            destination="$resources/net/hasor/neta/internal/natives/$library/$(basename "$(dirname "$file")")"
            mkdir -p "$destination"
            install -m 644 "$file" "$destination/"
            count=$((count+1))
        done
        (( count > 0 )) || { echo "No $library binaries in $source" >&2; return 1; }
        if [[ "$library" == openssl ]]; then
            mkdir -p "$resources/META-INF"
            install -m 644 "$source/LICENSE-OpenSSL.txt" "$resources/META-INF/"
        fi
        echo "$library: $count libraries updated in $resources"
    done
}
