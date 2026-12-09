#!/bin/sh
# arranca la parte cloud en un contenedor: API_Central y WM_Registry en segundo plano y WM_Central delante
# los argumentos son los de central_app (puerto_tcp broker [puerto_http])
cd "$(dirname "$0")" || exit 1

# si no hay certificado del Registry lo genero (en Railway el https lo pone su proxy: REGISTRY_SIN_TLS=1)
if [ "$REGISTRY_SIN_TLS" != "1" ] && [ ! -f WM_Registry/certs/cert.pem ]; then
    sh WM_Registry/generar_certs.sh "$REGISTRY_HOST"
fi

# si uno de los dos se cae lo vuelvo a lanzar; Central sigue regando sin ellos
(cd API_Central && while true; do node server.js; echo "[NUBE] API_Central se ha parado, la relanzo en 2 s"; sleep 2; done) &
(cd WM_Registry && while true; do node registry.js; echo "[NUBE] WM_Registry se ha parado, lo relanzo en 2 s"; sleep 2; done) &

exec ./central_app "$@"
