#!/bin/bash
# Python for a server whose scheduled tasks run in a restricted environment without
# it. Called by update.sh. Needs in DIR: ca.pem and lib/ (see README.md).
set -euo pipefail

dir=${1:?Usage: python.sh DIR}
cd "$dir"
export MAMBA_ROOT_PREFIX=$PWD/mamba HOME=$PWD/mamba MAMBA_SSL_VERIFY=$PWD/ca.pem
mkdir -p mamba
curl -fsSL -o mamba/micromamba https://github.com/mamba-org/micromamba-releases/releases/latest/download/micromamba-linux-64
chmod 700 mamba/micromamba
LD_LIBRARY_PATH=$PWD/lib mamba/micromamba create --yes --quiet --prefix "$PWD/venv" --channel conda-forge --override-channels \
    python=3.13 numpy "pillow>=11" skyfield ca-certificates
cp -n lib/* venv/lib/
venv/bin/python -c "import numpy, PIL, skyfield; print('Python is ready')"
