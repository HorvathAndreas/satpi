#!/bin/bash
# Python for a server whose scheduled tasks run in a restricted environment (chroot)
# without it. Called by update.sh. Needs in DIR: ca.pem and lib/ (see README.md).
set -euo pipefail

build=20260718
version=3.13.14
dir=${1:?Usage: python.sh DIR}
cd "$dir"
export CURL_CA_BUNDLE=$PWD/ca.pem HOME=$PWD

curl -fsSL "https://github.com/astral-sh/python-build-standalone/releases/download/$build/cpython-$version%2B$build-x86_64-unknown-linux-gnu-install_only_stripped.tar.gz" | tar xz
mkdir -p venv/bin
# The libraries that the environment lacks are in lib/
cat > venv/bin/python <<END
#!/bin/bash
LD_LIBRARY_PATH=$PWD/lib SSL_CERT_FILE=$PWD/ca.pem exec $PWD/python/bin/python3 "\$@"
END
chmod 755 venv/bin/python
