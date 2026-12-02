#!/bin/sh
# Certificado autofirmado para WM_Registry (válido 1 año).
# Lleva SAN con los nombres por los que se conecta el Monitor; sin ellos libcurl rechaza el certificado.
# Uso: ./generar_certs.sh [nombre_o_ip_extra]   (p. ej. la IP del PC del laboratorio donde corre)
cd "$(dirname "$0")" || exit 1
mkdir -p certs
SAN="DNS:localhost,DNS:central,IP:127.0.0.1"
if [ -n "$1" ]; then
    case "$1" in
        *[!0-9.]*) SAN="$SAN,DNS:$1" ;;
        *) SAN="$SAN,IP:$1" ;;
    esac
fi
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
    -keyout certs/key.pem -out certs/cert.pem \
    -subj "/CN=WM_Registry" -addext "subjectAltName=$SAN" || exit 1
chmod 600 certs/key.pem
echo "Generado certs/cert.pem con $SAN. El Monitor lo usa con REGISTRY_CA=<ruta>/cert.pem"
