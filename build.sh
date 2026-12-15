#!/usr/bin/env bash
# ==============================================================================
# rtun Multi-Platform Build Script
# Compiles Linux x86_64, Linux ARMv5l, Linux ARMv7l (Router/JDBox Athena), and macOS ARM64 (M1-M4)
# Outputs all binaries into a clean, flat ./release directory
# ==============================================================================

set -euo pipefail

# Ensure local bin tools (zig, cargo-zigbuild) are in PATH
export PATH="$HOME/.local/bin:$PATH"

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RELEASE_DIR="${PROJECT_ROOT}/release"

# Color helpers
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

# 1. Clean and recreate release directory
log_info "Preparing output directory: ${RELEASE_DIR}"
rm -rf "${RELEASE_DIR}"
mkdir -p "${RELEASE_DIR}"

TARGET="${1:-all}"

# --- Build Tasks ---

build_linux_amd64() {
    log_info "Building Linux x86_64 (amd64)..."
    cargo build --release
    cp "${PROJECT_ROOT}/target/release/rtun-server" "${RELEASE_DIR}/rtun-server-linux-amd64"
    cp "${PROJECT_ROOT}/target/release/rtun-client" "${RELEASE_DIR}/rtun-client-linux-amd64"
    log_success "Linux amd64 built successfully."
}

build_linux_armv5l() {
    log_info "Building Linux ARMv5l (ARMv5TE, Statically Linked Musl)..."
    rustup target add armv5te-unknown-linux-musleabi >/dev/null 2>&1 || true
    RUSTFLAGS="-C target-feature=+crt-static -C linker=rust-lld" \
        cargo build --target armv5te-unknown-linux-musleabi --release
    cp "${PROJECT_ROOT}/target/armv5te-unknown-linux-musleabi/release/rtun-server" "${RELEASE_DIR}/rtun-server-linux-armv5l"
    cp "${PROJECT_ROOT}/target/armv5te-unknown-linux-musleabi/release/rtun-client" "${RELEASE_DIR}/rtun-client-linux-armv5l"
    log_success "Linux ARMv5l built successfully."
}

build_linux_armv7l() {
    log_info "Building Linux ARMv7l (JDBox Athena / Routers, Statically Linked Musl)..."
    rustup target add armv7-unknown-linux-musleabihf >/dev/null 2>&1 || true
    RUSTFLAGS="-C target-feature=+crt-static -C linker=rust-lld" \
        cargo build --target armv7-unknown-linux-musleabihf --release
    cp "${PROJECT_ROOT}/target/armv7-unknown-linux-musleabihf/release/rtun-server" "${RELEASE_DIR}/rtun-server-linux-armv7l"
    cp "${PROJECT_ROOT}/target/armv7-unknown-linux-musleabihf/release/rtun-client" "${RELEASE_DIR}/rtun-client-linux-armv7l"
    log_success "Linux ARMv7l built successfully."
}

build_linux_arm64() {
    log_info "Building Linux ARM64 (aarch64, Statically Linked Musl)..."
    rustup target add aarch64-unknown-linux-musl >/dev/null 2>&1 || true
    cargo zigbuild --target aarch64-unknown-linux-musl --release
    cp "${PROJECT_ROOT}/target/aarch64-unknown-linux-musl/release/rtun-server" "${RELEASE_DIR}/rtun-server-linux-arm64"
    cp "${PROJECT_ROOT}/target/aarch64-unknown-linux-musl/release/rtun-client" "${RELEASE_DIR}/rtun-client-linux-arm64"
    log_success "Linux ARM64 built successfully."
}

build_darwin_arm64() {
    log_info "Building macOS ARM64 (Apple Silicon M1-M4)..."
    rustup target add aarch64-apple-darwin >/dev/null 2>&1 || true
    cargo zigbuild --target aarch64-apple-darwin --release
    cp "${PROJECT_ROOT}/target/aarch64-apple-darwin/release/rtun-server" "${RELEASE_DIR}/rtun-server-darwin-arm64"
    cp "${PROJECT_ROOT}/target/aarch64-apple-darwin/release/rtun-client" "${RELEASE_DIR}/rtun-client-darwin-arm64"
    log_success "macOS ARM64 built successfully."
}

build_windows_amd64() {
    log_info "Building Windows x86_64 (amd64)..."
    rustup target add x86_64-pc-windows-gnu >/dev/null 2>&1 || true
    CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc \
        cargo build --target x86_64-pc-windows-gnu --release
    cp "${PROJECT_ROOT}/target/x86_64-pc-windows-gnu/release/rtun-server.exe" "${RELEASE_DIR}/rtun-server-windows-amd64.exe"
    cp "${PROJECT_ROOT}/target/x86_64-pc-windows-gnu/release/rtun-client.exe" "${RELEASE_DIR}/rtun-client-windows-amd64.exe"
    log_success "Windows amd64 built successfully."
}

build_windows_arm64() {
    log_info "Building Windows ARM64 (aarch64)..."
    rustup target add aarch64-pc-windows-gnullvm >/dev/null 2>&1 || true
    cargo zigbuild --target aarch64-pc-windows-gnullvm --release
    cp "${PROJECT_ROOT}/target/aarch64-pc-windows-gnullvm/release/rtun-server.exe" "${RELEASE_DIR}/rtun-server-windows-arm64.exe"
    cp "${PROJECT_ROOT}/target/aarch64-pc-windows-gnullvm/release/rtun-client.exe" "${RELEASE_DIR}/rtun-client-windows-arm64.exe"
    log_success "Windows ARM64 built successfully."
}

# 2. Execute builds according to argument
case "${TARGET}" in
    amd64|linux-amd64)
        build_linux_amd64
        ;;
    armv5|armv5l|linux-armv5l)
        build_linux_armv5l
        ;;
    armv7|armv7l|linux-armv7l)
        build_linux_armv7l
        ;;
    arm64|linux-arm64|aarch64)
        build_linux_arm64
        ;;
    darwin|macos|m4|darwin-arm64)
        build_darwin_arm64
        ;;
    windows|win|windows-amd64)
        build_windows_amd64
        ;;
    windows-arm64|win-arm64)
        build_windows_arm64
        ;;
    all)
        build_linux_amd64
        build_linux_armv5l
        build_linux_armv7l
        build_linux_arm64
        build_darwin_arm64
        build_windows_amd64
        build_windows_arm64
        ;;
    *)
        echo "Usage: $0 [all|amd64|armv5l|armv7l|arm64|macos|windows|windows-arm64]"
        exit 1
        ;;
esac

# 3. Copy default configuration templates and init scripts to release directory
log_info "Copying configuration templates and service scripts..."
cp "${PROJECT_ROOT}/server.yaml" "${RELEASE_DIR}/server.yaml"
cp "${PROJECT_ROOT}/client.yaml" "${RELEASE_DIR}/client.yaml"

# OpenWrt procd service script
cat << 'EOF' > "${RELEASE_DIR}/rtun-server.init"
#!/bin/sh /etc/rc.common

START=99
STOP=10
USE_PROCD=1

# 优先匹配 rtun-server，其次 rtun-server-linux-armv7l / rtun-server-linux-armv5l
if [ -x "/mnt/mmcblk0p27/rtun/rtun-server" ]; then
    PROG="/mnt/mmcblk0p27/rtun/rtun-server"
elif [ -x "/mnt/mmcblk0p27/rtun/rtun-server-linux-armv7l" ]; then
    PROG="/mnt/mmcblk0p27/rtun/rtun-server-linux-armv7l"
elif [ -x "/mnt/mmcblk0p27/rtun/rtun-server-linux-armv5l" ]; then
    PROG="/mnt/mmcblk0p27/rtun/rtun-server-linux-armv5l"
else
    PROG="/mnt/mmcblk0p27/rtun/rtun-server-linux-armv7l"
fi

CONF="/mnt/mmcblk0p27/rtun/server.yaml"

start_service() {
    [ -x "$PROG" ] || {
        echo "Error: Binary not found at $PROG" >&2
        return 1
    }
    [ -f "$CONF" ] || {
        echo "Error: Config not found at $CONF" >&2
        return 1
    }

    procd_open_instance
    procd_set_param command "$PROG" -c "$CONF"
    
    # 捕获日志到系统 logd (可通过 logread 查看)
    procd_set_param stdout 1
    procd_set_param stderr 1
    
    # 自动重启守护: 运行满60秒重置计数，崩溃后等待5秒，无限次重启 (-1)
    procd_set_param respawn 60 5 -1
    
    # 提升最大打开文件句柄数
    procd_set_param limits nofile="65535 65535"
    
    procd_close_instance
}

stop_service() {
    echo "Stopping rtun-server..."
}
EOF
chmod +x "${RELEASE_DIR}/rtun-server.init"

# 4. Display summary
echo ""
echo "=============================================================================="
log_success "Build completed! Output files in ${RELEASE_DIR}:"
echo "=============================================================================="
for f in "${RELEASE_DIR}"/*; do
    if [ -f "$f" ]; then
        printf "  %-34s %8s\n" "$(basename "$f")" "$(du -h "$f" | awk '{print $1}')"
    fi
done
echo "=============================================================================="
