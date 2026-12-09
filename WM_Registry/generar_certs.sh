#!/bin/sh
# certificado autofirmado para el Registry (HTTPS), dura 1 año
# el SAN hace falta porque si no libcurl lo rechaza en el Monitor
# uso: ./generar_certs.sh [ip]   (la ip del PC del laboratorio, si el Monitor esta en otro PC)
cd "$(dirname "$0")" || exit 1
mkdir -p certs
SAN="DNS:localhost,DNS:central,IP:127.0.0.1"
[ -n "$1" ] && SAN="$SAN,IP:$1"
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
    -keyout certs/key.pem -out certs/cert.pem \
    -subj "/CN=WM_Registry" -addext "subjectAltName=$SAN" || exit 1
echo "Generado certs/cert.pem con $SAN"
