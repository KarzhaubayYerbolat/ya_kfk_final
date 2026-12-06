#!/usr/bin/env bash
# Генерация CA и сертификатов (mTLS) для основного кластера Kafka и его клиентов.
# CN сертификата = имя principal-а в ACL (ssl.principal.mapping.rules).
set -e
export MSYS_NO_PATHCONV=1
P=kafka-secret
cd "$(dirname "$0")/../certs"

openssl req -x509 -newkey rsa:2048 -nodes -days 365 -keyout ca.key -out ca.crt -subj "/CN=kafka-ca"
openssl pkcs12 -export -nokeys -in ca.crt -out kafka.truststore.p12 -jdktrust anyExtendedKeyUsage -passout pass:$P

# брокеры + клиенты
for n in kafka-a1 kafka-a2 kafka-a3 admin shop-api client-api moderator stream-processor connect mirror-maker; do
  openssl req -newkey rsa:2048 -nodes -keyout $n.key -out $n.csr -subj "/CN=$n"
  echo "subjectAltName=DNS:$n,DNS:localhost" > $n.ext
  openssl x509 -req -in $n.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -out $n.crt -extfile $n.ext
  openssl pkcs12 -export -in $n.crt -inkey $n.key -name $n -out $n.keystore.p12 -passout pass:$P
  rm $n.csr $n.ext
done
rm -f ca.srl
chmod 644 *.key *.crt *.p12
