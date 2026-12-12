#!/bin/sh
# Units are installed, not enabled: the Ansible role enables each host's roles.
set -e
# The key-encryption key (SE2029): outside the engine directory, made once on
# a host that has none. Every node of a data centre needs the same one: copy
# one host's /etc/sprigdb/kek to the others before their first start.
if [ ! -e /etc/sprigdb/kek ] && [ -d /etc/sprigdb ]; then
    umask 027
    head -c 32 /dev/urandom | od -An -v -tx1 | tr -d ' \n' >/etc/sprigdb/kek
    chgrp sprigdb /etc/sprigdb/kek 2>/dev/null || true
fi
command -v systemctl >/dev/null && systemctl daemon-reload || true
