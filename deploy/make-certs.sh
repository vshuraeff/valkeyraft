#!/usr/bin/env bash
# trial only. do not use this ca or these private keys in production.
set -euo pipefail
umask 077
if [[ $# != 3 || ! $1 =~ ^[a-z0-9][a-z0-9-]{0,39}$ || $1 == *- || ! $2 =~ ^[1-9][0-9]{0,3}$ ]]; then
    printf 'usage: bash deploy/make-certs.sh cluster_name node_count new_directory\n' >&2
    exit 2
fi
mkdir -- "$3"
cd -- "$3"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "/CN=$1 trial CA" -days 31 -keyout ca.key -out ca.pem \
    -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign
for ((i=0; i<$2; i++)); do
    name=node-$i.$1.valkeyraft.internal
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
        -subj "/CN=$name" -keyout "node-$i.key" -out request.pem \
        -addext "subjectAltName=DNS:$name" -addext extendedKeyUsage=serverAuth,clientAuth
    openssl x509 -req -in request.pem -CA ca.pem -CAkey ca.key -set_serial "$((i+1))" \
        -days 30 -copy_extensions copy -out "node-$i.pem"
done
rm request.pem
