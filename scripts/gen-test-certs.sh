#!/usr/bin/env bash
# Regenerates the TEST-ONLY TLS material in src/main/resources/tls (password: changeit).
#   truststore.p12  - trusts the throwaway "POC Test CA"
#   server.p12      - server cert for 127.0.0.1 / localhost, signed by the CA
#   wronghost.p12   - server cert for wrong.example (hostname-verification demo)
#   client.p12      - client cert CN=poc-client for mutual TLS
# Never use these files outside this POC.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=src/main/resources/tls; P=changeit; W=$(mktemp -d); trap 'rm -rf "$W"' EXIT
mkdir -p "$OUT"; rm -f "$OUT"/*.p12

keytool -genkeypair -keystore "$W/ca.p12" -storetype PKCS12 -storepass $P -alias ca \
  -dname "CN=POC Test CA" -keyalg RSA -keysize 2048 -validity 3650 -ext bc:c
keytool -exportcert -keystore "$W/ca.p12" -storepass $P -alias ca -rfc -file "$W/ca.pem"
keytool -importcert -keystore "$OUT/truststore.p12" -storetype PKCS12 -storepass $P -alias ca -file "$W/ca.pem" -noprompt

issue() { # name alias dname san eku
  keytool -genkeypair -keystore "$OUT/$1.p12" -storetype PKCS12 -storepass $P -alias "$2" \
    -dname "$3" -keyalg RSA -keysize 2048 -validity 3650
  keytool -certreq -keystore "$OUT/$1.p12" -storepass $P -alias "$2" -file "$W/$1.csr"
  keytool -gencert -keystore "$W/ca.p12" -storepass $P -alias ca -infile "$W/$1.csr" -outfile "$W/$1.pem" \
    -rfc -validity 3650 ${4:+-ext san=$4} -ext eku=$5
  keytool -importcert -keystore "$OUT/$1.p12" -storepass $P -alias ca -file "$W/ca.pem" -noprompt
  keytool -importcert -keystore "$OUT/$1.p12" -storepass $P -alias "$2" -file "$W/$1.pem"
}
issue server    server "CN=localhost"     "ip:127.0.0.1,dns:localhost" serverAuth
issue wronghost server "CN=wrong.example" "dns:wrong.example"          serverAuth
issue client    client "CN=poc-client"    ""                           clientAuth
ls -l "$OUT"
