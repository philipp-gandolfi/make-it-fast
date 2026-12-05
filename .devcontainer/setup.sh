#!/usr/bin/env bash
# Runs once when the codespace is created: installs make and a local
# PostgreSQL for the Order Pipeline module, and sets the password that
# PGURL below uses.
set -euo pipefail
sudo apt-get update
sudo apt-get install -y --no-install-recommends make postgresql
sudo service postgresql start
sudo -u postgres psql -q -c "ALTER USER postgres PASSWORD 'postgres'"
