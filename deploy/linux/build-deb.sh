#!/bin/sh
# Usage: sh deploy/linux/build-deb.sh .local/artifacts/kafka/franzfer .local/debs
set -eu
# dpkg-deb requires a traversable DEBIAN directory even under a private CI umask.
umask 022
binary=${1:?pass the path to the native franzfer binary}
out=${2:?pass a package output directory}
version=$("$binary" --version | awk '$1 == "franzfer" { print $2 }')
dpkg --validate-version "$version"
arch=$(dpkg --print-architecture)
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
mkdir -p "$root/DEBIAN" "$out"
install -Dm755 "$binary" "$root/usr/bin/franzfer"
install -Dm644 deploy/linux/franzfer.service "$root/lib/systemd/system/franzfer.service"
example=/usr/share/franzfer/franzfer.toml.example
install -Dm644 deploy/linux/franzfer.toml.example "$root$example"
"$root/usr/bin/franzfer" --config "$root$example" check-config --json
cat > "$root/DEBIAN/control" <<EOF
Package: franzfer
Version: $version
Architecture: $arch
Maintainer: Franzfer packaging team <packaging@example.invalid>
Depends: libc6 (>= 2.36), libgcc-s1, libssl3, libsasl2-2, zlib1g, adduser
Description: File delivery agent for Kafka
EOF
cat > "$root/DEBIAN/postinst" <<'EOF'
#!/bin/sh
set -eu
if ! getent passwd franzfer >/dev/null; then
    adduser --system --group --no-create-home --home /nonexistent franzfer
fi
test "$(id -u franzfer)" -ne 0
for path in /etc/franzfer /srv/franzfer/certs; do
    if [ ! -d "$path" ]; then install -d -o root -g franzfer -m 0750 "$path"; fi
done
for path in /srv/franzfer/state /srv/franzfer/exchange; do
    if [ ! -d "$path" ]; then install -d -o franzfer -g franzfer -m 0700 "$path"; fi
done
if [ -d /run/systemd/system ]; then systemctl daemon-reload; fi
EOF
chmod 0755 "$root/DEBIAN/postinst"
# Do not ship mktemp's private directory mode as the package root.
chmod 0755 "$root"
dpkg-deb --root-owner-group --build "$root" "$out/franzfer_${version}_${arch}.deb"
