#!/bin/sh
# Pembungkus untuk menjalankan skrip Python di container Hadoop (Hadoop Streaming).
# Image apache/hadoop tidak selalu menyediakan "python3", sehingga skrip ini
# memakai python3 jika ada, dan python jika tidak.
# Pemakaian: sh run_py.sh mapper.py
PY=$(command -v python3 || command -v python) || {
  echo "python tidak ditemukan di container" >&2
  exit 127
}
exec "$PY" "$@"