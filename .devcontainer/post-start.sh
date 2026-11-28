#!/usr/bin/env bash
# Runs on every start. Codespaces' network path drops large TLS ClientHellos (the
# post-quantum X25519MLKEM768 key share used by uv/rustls and Go/Docker), which makes
# PyPI and registry connections hang. TCP MTU probing lets the kernel recover from
# that path-MTU black hole. Runtime-only; resets when the container stops.
sudo sysctl -w net.ipv4.tcp_mtu_probing=1 >/dev/null 2>&1 || echo "warn: could not enable tcp_mtu_probing"
