FROM ubuntu:22.04
RUN apt-get update && apt-get install -y gcc sqlite3 libsqlite3-dev librdkafka-dev libssl-dev
WORKDIR /app
COPY . .
RUN mkdir -p /app/db_data
RUN gcc -o central_app WM_Central/WM_Central.c comun/cifrado.c -lsqlite3 -lrdkafka -lpthread -lcrypto
CMD ["./central_app", "8080", "broker:29092"]
