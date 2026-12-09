# parte cloud: WM_Central (C) + API_Central y WM_Registry (Node) en el mismo contenedor, comparten el SQLite
# uso la imagen de Node 20 (Debian) porque la de ubuntu:22.04 trae un Node demasiado viejo
FROM node:20-bookworm
RUN apt-get update && apt-get install -y gcc sqlite3 libsqlite3-dev librdkafka-dev libssl-dev openssl
WORKDIR /app
COPY . .
RUN mkdir -p /app/db_data
RUN gcc -o central_app WM_Central/WM_Central.c comun/cifrado.c -lsqlite3 -lrdkafka -lpthread -lcrypto
# sqlite3 lo compilo aquí, el que viene ya compilado pide una glibc más nueva que la de bookworm
RUN cd API_Central && npm ci --omit=dev --build-from-source && cd ../WM_Registry && npm ci --omit=dev --build-from-source
RUN chmod +x iniciar_nube.sh WM_Registry/generar_certs.sh
ENTRYPOINT ["./iniciar_nube.sh"]
CMD ["8080", "broker:29092"]
