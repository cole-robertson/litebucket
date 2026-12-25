#!/usr/bin/env sh
# Install prebuilt LiteBucket CLI (`litebucket`) and SQLite loadable VFS (`liblitebucket.so` / `.dylib`)
# from GitHub Releases with SHA-256 verification.
#
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/cole-robertson/litebucket/main/scripts/install.sh | sh
#   LITEBUCKET_VERSION=v0.2.10 sh install.sh
set -eu

REPO="cole-robertson/litebucket"
BIN_DIR="${LITEBUCKET_BIN_DIR:-$HOME/.local/bin}"
LIB_DIR="${LITEBUCKET_LIB_DIR:-$HOME/.local/lib}"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
ARCH="$(uname -m | tr '[:upper:]' '[:lower:]')"

case "$OS" in
  linux)
    LIB_NAME="liblitebucket.so"
    case "$ARCH" in
      x86_64|amd64) PLATFORM="x86_64-linux" ;;
      aarch64|arm64) PLATFORM="aarch64-linux" ;;
      *) echo "Unsupported Linux architecture: $ARCH" >&2; exit 1 ;;
    esac
    ;;
  darwin)
    LIB_NAME="liblitebucket.dylib"
    case "$ARCH" in
      arm64|aarch64) PLATFORM="arm64-darwin" ;;
      x86_64|amd64) PLATFORM="x86_64-darwin" ;;
      *) echo "Unsupported macOS architecture: $ARCH" >&2; exit 1 ;;
    esac
    ;;
  *)
    echo "Unsupported OS: $OS (build from source with: cargo install litebucket)" >&2
    exit 1
    ;;
esac

if [ -n "${LITEBUCKET_VERSION:-}" ]; then
  BASE_URL="https://github.com/${REPO}/releases/download/${LITEBUCKET_VERSION}"
else
  BASE_URL="https://github.com/${REPO}/releases/latest/download"
fi

TARBALL="litebucket-${PLATFORM}.tar.gz"
TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT

echo "Downloading ${TARBALL} from ${BASE_URL}..."
curl -fsSL "${BASE_URL}/${TARBALL}" -o "${TMPDIR}/${TARBALL}"
curl -fsSL "${BASE_URL}/${TARBALL}.sha256" -o "${TMPDIR}/${TARBALL}.sha256"

echo "Verifying SHA-256 checksum..."
(
  cd "$TMPDIR"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -c "${TARBALL}.sha256"
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 -c "${TARBALL}.sha256"
  else
    echo "Warning: sha256sum/shasum not found; skipping checksum verification." >&2
  fi
)

tar -xzf "${TMPDIR}/${TARBALL}" -C "$TMPDIR"
mkdir -p "$BIN_DIR" "$LIB_DIR"
install -m 755 "${TMPDIR}/litebucket" "${BIN_DIR}/litebucket"
install -m 755 "${TMPDIR}/${LIB_NAME}" "${LIB_DIR}/${LIB_NAME}"
# The library starts it from its own folder. Releases up to v0.8.0 have none.
if [ -f "${TMPDIR}/litebucket-worker" ]; then
  install -m 755 "${TMPDIR}/litebucket-worker" "${LIB_DIR}/litebucket-worker"
fi

echo ""
echo "Installed:"
echo "  CLI: ${BIN_DIR}/litebucket"
echo "  VFS: ${LIB_DIR}/${LIB_NAME}"
echo ""
case ":${PATH}:" in
  *":${BIN_DIR}:"*) ;;
  *) echo "Add to PATH: export PATH=\"${BIN_DIR}:\$PATH\"" ;;
esac
echo "Run 'litebucket doctor' to verify your S3/R2 bucket."
