#include <sys/types.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <ctype.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <string.h>
#include <strings.h>
#include <signal.h>
#include <time.h>
#include <sqlite3.h>
#include <pthread.h>
#include <librdkafka/rdkafka.h>
#include <openssl/crypto.h>
#include <openssl/sha.h>
#include "../comun/cifrado.h"

int s = -1;      // socket servidor TCP (estaciones)
int s_http = -1; // socket servidor HTTP (panel web)
int error_entrega_kafka = 0; // el callback lo pone a 1 si Kafka no confirma la entrega

int descifrar_trama_estacion(char *mensaje, size_t tam, char *id_ws, size_t tam_id, const char *ip); // está más abajo

// cierra los sockets abiertos cuando termina Central
void finalizar(int senyal) {
    printf("\nApagando servidor WM_Central...\n");
    if (s != -1) {
        close(s);
    }
    if (s_http != -1) {
        close(s_http);
    }
    exit(0);
}

// guarda una línea con la última petición o evento para mostrarla en el panel web
void guardar_ultima_peticion(const char *texto) {
    FILE *f = fopen("db_data/ultima_peticion.txt", "w");
    if (f) {
        fprintf(f, "%s", texto);
        fclose(f);
    }
}

// lee del fichero el último evento guardado para el panel
void leer_ultima_peticion(char *buffer, size_t tam) {
    FILE *f = fopen("db_data/ultima_peticion.txt", "r");
    if (f) {
        if (fgets(buffer, (int)tam, f) != NULL) {
            buffer[strcspn(buffer, "\r\n\"\\")] = '\0'; // limpia retornos de carro, saltos de línea y caracteres especiales del bufer
            fclose(f);
            return;
        }
        fclose(f);
    }
    snprintf(buffer, tam, "Ninguna petición registrada todavía");
}

// copia el texto escapando lo que rompe el json (comillas, barras...)
void escapar_json(const char *texto, char *destino, size_t tam) {
    size_t j = 0;
    for (size_t i = 0; texto[i] != '\0' && j + 7 < tam; i++) {
        unsigned char c = (unsigned char)texto[i];
        if (c == '"' || c == '\\') {
            destino[j++] = '\\';
            destino[j++] = (char)c;
        } else if (c < 0x20) {
            j += snprintf(destino + j, tam - j, "\\u%04x", c);
        } else {
            destino[j++] = (char)c;
        }
    }
    destino[j] = '\0';
}

// lee los segundos del riego (entre 1 y 86400), devuelve 0 si no valen
int leer_segundos_riego(const char *texto) {
    char *fin = NULL;
    if (texto == NULL) {
        return 0;
    }
    long valor = strtol(texto, &fin, 10);
    if (fin == texto) {
        return 0;
    }
    while (*fin == ' ' || *fin == '\r' || *fin == '\n') {
        fin++;
    }
    if (*fin != '\0' || valor < 1 || valor > 86400) {
        return 0;
    }
    return (int)valor;
}

// guarda un evento en la tabla auditoria y en db_data/auditoria.log (#30)
// cuándo, quién, desde dónde, qué, a qué recurso, resultado y detalle (nunca claves)
void auditar(const char *origen, const char *id_origen, const char *ip, const char *accion,
             const char *recurso, const char *resultado, const char *detalle) {
    char fecha_hora[32];
    time_t ahora = time(NULL);
    struct tm tm_utc;
    gmtime_r(&ahora, &tm_utc);
    strftime(fecha_hora, sizeof(fecha_hora), "%Y-%m-%dT%H:%M:%SZ", &tm_utc); // fecha en UTC (ISO 8601)
    if (id_origen == NULL) {
        id_origen = "";
    }
    if (ip == NULL) {
        ip = "N/A";
    }
    if (recurso == NULL) {
        recurso = "";
    }
    if (detalle == NULL) {
        detalle = "";
    }

    // 1) a la tabla, con busy_timeout para que los hijos del fork no se pisen
    sqlite3 *db = NULL;
    if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
        sqlite3_busy_timeout(db, 3000);
        sqlite3_stmt *stmt = NULL;
        const char *sql = "INSERT INTO auditoria (fecha_hora, origen, id_origen, ip, accion, recurso, resultado, detalle) VALUES (?, ?, ?, ?, ?, ?, ?, ?);";
        if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
            sqlite3_bind_text(stmt, 1, fecha_hora, -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 2, origen, -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 3, id_origen, -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 4, ip, -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 5, accion, -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 6, recurso, -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 7, resultado, -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 8, detalle, -1, SQLITE_TRANSIENT);
            if (sqlite3_step(stmt) != SQLITE_DONE) {
                fprintf(stderr, "[AUDITORIA] No se pudo guardar el evento en SQLite.\n");
            }
        }
        sqlite3_finalize(stmt);
    }
    sqlite3_close(db);

    // 2) al fichero, con O_APPEND para que no se mezclen las líneas
    char e_origen[64], e_id[128], e_ip[64], e_accion[64], e_recurso[128], e_resultado[16], e_detalle[1024];
    escapar_json(origen, e_origen, sizeof(e_origen));
    escapar_json(id_origen, e_id, sizeof(e_id));
    escapar_json(ip, e_ip, sizeof(e_ip));
    escapar_json(accion, e_accion, sizeof(e_accion));
    escapar_json(recurso, e_recurso, sizeof(e_recurso));
    escapar_json(resultado, e_resultado, sizeof(e_resultado));
    escapar_json(detalle, e_detalle, sizeof(e_detalle));
    char linea[2048];
    int n = snprintf(linea, sizeof(linea),
                     "{\"fecha_hora\":\"%s\",\"origen\":\"%s\",\"id_origen\":\"%s\",\"ip\":\"%s\",\"accion\":\"%s\","
                     "\"recurso\":\"%s\",\"resultado\":\"%s\",\"detalle\":\"%s\"}\n",
                     fecha_hora, e_origen, e_id, e_ip, e_accion, e_recurso, e_resultado, e_detalle);
    int fd = open("db_data/auditoria.log", O_WRONLY | O_CREAT | O_APPEND, 0640);
    if (fd != -1) {
        if (write(fd, linea, n) != n) {
            fprintf(stderr, "[AUDITORIA] No se pudo escribir en auditoria.log.\n");
        }
        close(fd);
    }
}

// guarda la última petición del operario para la API (#18)
void anotar_peticion_operario(sqlite3 *db, const char *id_operario, const char *id_estacion, const char *resultado) {
    sqlite3_stmt *stmt = NULL;
    const char *sql = "UPDATE operarios SET ultima_peticion = CAST(strftime('%s','now') AS INTEGER), ultima_estacion = ?, ultimo_resultado = ? WHERE id = ?;";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, resultado, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 3, id_operario, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) != SQLITE_DONE) {
            fprintf(stderr, "[CENTRAL] No se pudo guardar la última petición de %s.\n", id_operario);
        }
    }
    sqlite3_finalize(stmt);
}

// añade una columna si todavía no existe en la tabla
int asegurar_columna(sqlite3 *db, const char *tabla, const char *columna, const char *tipo) {
    char sql[256];
    char *err_msg = NULL;
    sqlite3_stmt *stmt = NULL;
    int existe = 0;
    int paso = SQLITE_DONE;
    snprintf(sql, sizeof(sql), "PRAGMA table_info(%s);", tabla);
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        return -1;
    }
    while ((paso = sqlite3_step(stmt)) == SQLITE_ROW) {
        const unsigned char *nombre = sqlite3_column_text(stmt, 1);
        if (nombre && strcmp((const char *)nombre, columna) == 0) {
            existe = 1;
            break;
        }
    }
    sqlite3_finalize(stmt);
    if (existe) {
        return 0;
    }
    if (paso != SQLITE_DONE) {
        return -1;
    }
    snprintf(sql, sizeof(sql), "ALTER TABLE %s ADD COLUMN %s %s;", tabla, columna, tipo);
    if (sqlite3_exec(db, sql, NULL, NULL, &err_msg) != SQLITE_OK) {
        const char *detalle_error = err_msg;
        if (detalle_error == NULL) {
            detalle_error = "desconocido";
        }
        fprintf(stderr, "Error SQLite al añadir %s.%s: %s\n", tabla, columna, detalle_error);
        sqlite3_free(err_msg);
        return -1;
    }
    return 0;
}

// carga las estaciones iniciales desde el fichero de configuración
int cargar_estaciones_config(sqlite3 *db) {
    FILE *file = fopen("config/estaciones.txt", "r");
    if (file == NULL) {
        return -1;
    }
    sqlite3_stmt *stmt = NULL;
    const char *sql = "INSERT OR IGNORE INTO estaciones (id, ubicacion, estado, caudal, volumen, estado_pre_desconexion, ultimo_latido) VALUES (?, ?, 'DESCONECTADA', 0.0, 0.0, 'DISPONIBLE', 0);";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        fclose(file);
        return -1;
    }
    char linea[512];
    while (fgets(linea, sizeof(linea), file) != NULL) {
        linea[strcspn(linea, "\r\n")] = '\0';
        if (linea[0] == '\0') {
            continue;
        }
        char *id = strtok(linea, "#");
        char *ubicacion = strtok(NULL, "#");
        if (id == NULL || ubicacion == NULL) {
            continue;
        }
        sqlite3_reset(stmt);
        sqlite3_clear_bindings(stmt);
        sqlite3_bind_text(stmt, 1, id, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, ubicacion, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) != SQLITE_DONE) {
            sqlite3_finalize(stmt);
            fclose(file);
            return -1;
        }
    }
    sqlite3_finalize(stmt);
    fclose(file);
    return 0;
}

// carga los operarios iniciales desde el fichero de configuración
int cargar_operarios_config(sqlite3 *db) {
    FILE *file = fopen("config/operarios.txt", "r");
    if (file == NULL) {
        return -1;
    }
    sqlite3_stmt *stmt = NULL;
    const char *sql = "INSERT OR IGNORE INTO operarios (id, nombre) VALUES (?, ?);";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        fclose(file);
        return -1;
    }
    char linea[512];
    while (fgets(linea, sizeof(linea), file) != NULL) {
        linea[strcspn(linea, "\r\n")] = '\0';
        if (linea[0] == '\0') {
            continue;
        }
        char *id = strtok(linea, "#");
        char *nombre = strtok(NULL, "#");
        if (id == NULL || nombre == NULL) {
            continue;
        }
        sqlite3_reset(stmt);
        sqlite3_clear_bindings(stmt);
        sqlite3_bind_text(stmt, 1, id, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, nombre, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) != SQLITE_DONE) {
            sqlite3_finalize(stmt);
            fclose(file);
            return -1;
        }
    }
    sqlite3_finalize(stmt);
    fclose(file);
    return 0;
}

// lee de la BD la clave aes de una estación: 0 si la tiene, -1 si no (sin autenticar o revocada)
// las claves están en la tabla credenciales, nunca en el código
int leer_clave_bd(sqlite3 *db, const char *id_ws, unsigned char clave[CLAVE_BYTES]) {
    sqlite3_stmt *stmt = NULL;
    int resultado = -1;
    const char *sql = "SELECT clave_aes FROM credenciales WHERE id_ws = ? AND registrada = 1 AND clave_aes IS NOT NULL;";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, id_ws, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            const unsigned char *b64 = sqlite3_column_text(stmt, 0);
            unsigned char bytes[64];
            if (b64 != NULL && base64_decodificar((const char *)b64, bytes, sizeof(bytes)) == CLAVE_BYTES) {
                memcpy(clave, bytes, CLAVE_BYTES);
                resultado = 0;
            }
            OPENSSL_cleanse(bytes, sizeof(bytes));
        }
    }
    sqlite3_finalize(stmt);
    return resultado;
}

// ejecuta un UPDATE que solo necesita el id de la estación, 0 si va bien
int ejecutar_con_id(sqlite3 *db, const char *sql, const char *id) {
    sqlite3_stmt *stmt = NULL;
    int resultado = -1;
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, id, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) == SQLITE_DONE) {
            resultado = 0;
        }
    }
    sqlite3_finalize(stmt);
    return resultado;
}

// apunta el error de comunicación de una estación (o lo borra con NULL) para la API y el Front
// devuelve 1 si ha cambiado, así solo aviso una vez y no en cada mensaje
int marcar_incidencia(const char *id_ws, const char *texto) {
    sqlite3 *db = NULL;
    sqlite3_stmt *stmt = NULL;
    int cambiado = 0;
    if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
        sqlite3_busy_timeout(db, 2000);
        const char *sql = "UPDATE estaciones SET incidencia = NULL WHERE id = ? AND incidencia IS NOT NULL;";
        if (texto != NULL) {
            sql = "UPDATE estaciones SET incidencia = ? WHERE id = ? AND incidencia IS NULL;";
        }
        if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
            if (texto != NULL) {
                sqlite3_bind_text(stmt, 1, texto, -1, SQLITE_TRANSIENT);
                sqlite3_bind_text(stmt, 2, id_ws, -1, SQLITE_TRANSIENT);
            } else {
                sqlite3_bind_text(stmt, 1, id_ws, -1, SQLITE_TRANSIENT);
            }
            cambiado = sqlite3_step(stmt) == SQLITE_DONE && sqlite3_changes(db) > 0;
        }
        sqlite3_finalize(stmt);
    }
    sqlite3_close(db);
    return cambiado;
}

// guarda en SQLite un mensaje que aún debe enviarse a Kafka
// las órdenes a las estaciones (wm_ordenes_ws) se guardan ya cifradas con la clave de cada una
int guardar_mensaje_pendiente(sqlite3 *db, const char *topic, const char *payload) { // outbox: no publico directo en Kafka, lo guardo en SQLite y otro hilo lo envía; así no se pierde nada si Kafka cae
    char cifrado[1600];
    if (strcmp(topic, "wm_ordenes_ws") == 0) {
        unsigned char clave[CLAVE_BYTES];
        char id_ws[128];
        char datos[1400];
        snprintf(id_ws, sizeof(id_ws), "%s", payload);
        id_ws[strcspn(id_ws, "#")] = '\0'; // las órdenes empiezan por el id de la estación
        if (leer_clave_bd(db, id_ws, clave) != 0) {
            printf("[CENTRAL] %s no tiene clave (sin autenticar o revocada): no se le envia la orden %s\n", id_ws, payload);
            return 0;
        }
        int n = cifrar(clave, id_ws, payload, datos, sizeof(datos));
        OPENSSL_cleanse(clave, sizeof(clave));
        if (n < 0) {
            return -1;
        }
        snprintf(cifrado, sizeof(cifrado), "ENC#%s#%s", id_ws, datos);
        payload = cifrado;
    }
    sqlite3_stmt *stmt = NULL;
    const char *sql = "INSERT INTO kafka_outbox (topic, payload, creado) VALUES (?, ?, CAST(strftime('%s','now') AS INTEGER));";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        return -1;
    }
    sqlite3_bind_text(stmt, 1, topic, -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, payload, -1, SQLITE_TRANSIENT);
    int resultado = sqlite3_step(stmt);
    sqlite3_finalize(stmt);
    if (resultado != SQLITE_DONE) {
        return -1;
    }
    return 0;
}

// actualiza el cierre del riego y prepara el resumen para el operario
int finalizar_riego_central(const char *id_estacion, const char *volumen, const char *duracion, const char *causa) {
    sqlite3 *db = NULL;
    sqlite3_stmt *stmt = NULL;
    char id_operario[128] = "";
    char estado_anterior[64] = "";
    const char *volumen_texto = volumen;
    const char *duracion_texto = duracion;
    const char *causa_texto = causa;
    int resultado = -1;
    if (volumen_texto == NULL) {
        volumen_texto = "0";
    }
    if (duracion_texto == NULL) {
        duracion_texto = "0";
    }
    if (causa_texto == NULL) {
        causa_texto = "NORMAL";
    }
    if (sqlite3_open("db_data/water_management.db", &db) != SQLITE_OK) {
        if (db != NULL) {
            sqlite3_close(db);
        }
        return -1;
    }
    sqlite3_busy_timeout(db, 3000);
    if (sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) != SQLITE_OK) { // transacción: el cambio de estado y los mensajes al FO se guardan juntos o no se guarda nada
        sqlite3_close(db);
        return -1;
    }
    if (sqlite3_prepare_v2(db, "SELECT operario, estado FROM estaciones WHERE id = ?;", -1, &stmt, NULL) != SQLITE_OK) {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        sqlite3_close(db);
        return -1;
    }
    sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
    int paso_consulta = sqlite3_step(stmt);
    if (paso_consulta == SQLITE_ROW) {
        const unsigned char *op = sqlite3_column_text(stmt, 0);
        const unsigned char *estado = sqlite3_column_text(stmt, 1);
        if (op != NULL) {
            snprintf(id_operario, sizeof(id_operario), "%s", (const char *)op);
        }
        if (estado != NULL) {
            snprintf(estado_anterior, sizeof(estado_anterior), "%s", (const char *)estado);
        }
    } else if (paso_consulta != SQLITE_DONE) {
        sqlite3_finalize(stmt);
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        sqlite3_close(db);
        return -1;
    }
    sqlite3_finalize(stmt);
    stmt = NULL;
    if (id_operario[0] == '\0') {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        sqlite3_close(db);
        return 0;
    }
    const char *sql = "UPDATE estaciones SET estado = CASE WHEN ? = 'FUGA' OR ? = 'ENGINE_DESCONECTADO' THEN 'FUGA' WHEN estado = 'REGANDO' AND bloqueo_clima = 1 THEN 'FUERA_SERVICIO' WHEN estado = 'REGANDO' THEN 'DISPONIBLE' ELSE estado END, caudal = 0.0, volumen = ?, operario = NULL, riego_inicio = NULL, riego_fin = NULL, estado_pre_desconexion = CASE WHEN ? = 'ENGINE_DESCONECTADO' THEN 'DISPONIBLE' WHEN estado = 'DESCONECTADA' THEN 'DISPONIBLE' ELSE estado_pre_desconexion END WHERE id = ?;";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, causa_texto, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, causa_texto, -1, SQLITE_TRANSIENT);
        sqlite3_bind_double(stmt, 3, atof(volumen_texto));
        sqlite3_bind_text(stmt, 4, causa_texto, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 5, id_estacion, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) == SQLITE_DONE && sqlite3_changes(db) > 0) {
            resultado = 0;
        }
    }
    sqlite3_finalize(stmt);
    if (resultado == 0 && id_operario[0] != '\0' && strcmp(id_operario, "CENTRAL") != 0 && strcmp(id_operario, "MANUAL_WS") != 0) { // a CENTRAL y MANUAL_WS no se les avisa porque no hay ningún FO esperando
        if ((strcmp(causa_texto, "FUGA") == 0 || strcmp(causa_texto, "ENGINE_DESCONECTADO") == 0) &&
            strcmp(estado_anterior, "FUGA") != 0) {
            char error[512];
            snprintf(error, sizeof(error), "%s#%s#ERROR_AVERIA#%s#%.2f#%d",
                     id_operario, id_estacion, causa_texto, atof(volumen_texto), atoi(duracion_texto));
            if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", error) != 0) {
                resultado = -1;
            }
        }
        char resumen[512];
        snprintf(resumen, sizeof(resumen), "%s#%s#FIN_RIEGO (Causa: %s, Vol: %s L, Tiempo: %s s)",
                 id_operario, id_estacion, causa_texto, volumen_texto, duracion_texto);
        if (resultado == 0 && guardar_mensaje_pendiente(db, "wm_respuestas_fo", resumen) != 0) {
            resultado = -1;
        }
    }
    if (resultado == 0 && sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) == SQLITE_OK) {
        char info[256];
        snprintf(info, sizeof(info), "Fin de riego en %s (Vol: %s L, Tiempo: %s s)",
                 id_estacion, volumen_texto, duracion_texto);
        guardar_ultima_peticion(info);
    } else {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        resultado = -1;
    }
    sqlite3_close(db);
    return resultado;
}

// registra la avería de una estación y prepara el aviso correspondiente
int registrar_averia_central(sqlite3 *db, const char *id_estacion, const char *causa) {
    sqlite3_stmt *stmt = NULL;
    char estado_actual[64] = "";
    char operario_actual[128] = "";
    double volumen_actual = 0.0;
    int duracion_actual = 0;
    int resultado = -1;
    const char *causa_texto = causa;
    if (causa_texto == NULL || causa_texto[0] == '\0') {
        causa_texto = "FUGA";
    }
    if (sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) != SQLITE_OK) {
        return -1;
    }
    if (sqlite3_prepare_v2(db, "SELECT estado, operario, volumen, riego_inicio FROM estaciones WHERE id = ?;", -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            const unsigned char *estado = sqlite3_column_text(stmt, 0);
            const unsigned char *operario = sqlite3_column_text(stmt, 1);
            if (estado != NULL) {
                snprintf(estado_actual, sizeof(estado_actual), "%s", (const char *)estado);
            }
            if (operario != NULL) {
                snprintf(operario_actual, sizeof(operario_actual), "%s", (const char *)operario);
            }
            volumen_actual = sqlite3_column_double(stmt, 2);
            sqlite3_int64 inicio = sqlite3_column_int64(stmt, 3);
            if (inicio > 0) {
                duracion_actual = (int)(time(NULL) - (time_t)inicio);
            }
        }
    }
    sqlite3_finalize(stmt);
    stmt = NULL;
    if (estado_actual[0] == '\0') {
        goto error_averia;
    }
    const char *sql = "UPDATE estaciones SET estado = 'FUGA', estado_pre_desconexion = CASE WHEN ? = 'ENGINE_DESCONECTADO' THEN 'DISPONIBLE' WHEN estado = 'DESCONECTADA' THEN 'FUGA' ELSE estado_pre_desconexion END, caudal = 0.0, riego_fin = CASE WHEN operario IS NOT NULL AND riego_fin IS NULL THEN CAST(strftime('%s','now') AS INTEGER) ELSE riego_fin END, ultimo_latido = CAST(strftime('%s','now') AS INTEGER) WHERE id = ?;";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        goto error_averia;
    }
    sqlite3_bind_text(stmt, 1, causa_texto, -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, id_estacion, -1, SQLITE_TRANSIENT);
    if (sqlite3_step(stmt) != SQLITE_DONE || sqlite3_changes(db) == 0) {
        goto error_averia;
    }
    sqlite3_finalize(stmt);
    stmt = NULL;
    if (strcmp(estado_actual, "FUGA") != 0 &&
        (strcmp(estado_actual, "REGANDO") == 0 || strcmp(estado_actual, "DESCONECTADA") == 0) &&
        operario_actual[0] != '\0' && strcmp(operario_actual, "CENTRAL") != 0 && strcmp(operario_actual, "MANUAL_WS") != 0) {
        char mensaje[512];
        snprintf(mensaje, sizeof(mensaje), "%s#%s#ERROR_AVERIA#%s#%.2f#%d", operario_actual, id_estacion, causa_texto, volumen_actual, duracion_actual);
        if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", mensaje) != 0) {
            goto error_averia;
        }
    }
    if (sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) != SQLITE_OK) {
        goto error_averia;
    }
    resultado = 0;
    if (strcmp(estado_actual, "FUGA") != 0) {
        resultado = 1; // 1 = acaba de pasar a FUGA (para auditarlo solo una vez)
    }
    return resultado;

error_averia:
    sqlite3_finalize(stmt);
    sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
    return -1;
}

// actualiza la estación reparada y prepara el resumen pendiente
int registrar_reparacion_central(sqlite3 *db, const char *id_estacion) {
    sqlite3_stmt *stmt = NULL;
    char operario_actual[128] = "";
    double volumen_actual = 0.0;
    int duracion_actual = 0;
    int existe = 0;
    if (sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) != SQLITE_OK) {
        return -1;
    }
    if (sqlite3_prepare_v2(db, "SELECT operario, volumen, riego_inicio, riego_fin FROM estaciones WHERE id = ?;", -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            const unsigned char *operario = sqlite3_column_text(stmt, 0);
            if (operario != NULL) {
                snprintf(operario_actual, sizeof(operario_actual), "%s", (const char *)operario);
            }
            volumen_actual = sqlite3_column_double(stmt, 1);
            sqlite3_int64 inicio = sqlite3_column_int64(stmt, 2);
            sqlite3_int64 fin = sqlite3_column_int64(stmt, 3);
            if (inicio > 0 && fin > 0) {
                duracion_actual = (int)(fin - inicio);
            }
            else if (inicio > 0) {
                duracion_actual = (int)(time(NULL) - (time_t)inicio);
            }
            existe = 1;
        }
    }
    sqlite3_finalize(stmt);
    stmt = NULL;
    if (!existe) {
        goto error_reparacion;
    }
    const char *sql = "UPDATE estaciones SET estado = CASE WHEN estado = 'FUERA_SERVICIO' THEN 'FUERA_SERVICIO' ELSE 'DISPONIBLE' END, estado_pre_desconexion = CASE WHEN estado = 'DESCONECTADA' THEN 'DISPONIBLE' ELSE estado_pre_desconexion END, ultimo_latido = CAST(strftime('%s','now') AS INTEGER) WHERE id = ?;";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        goto error_reparacion;
    }
    sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
    if (sqlite3_step(stmt) != SQLITE_DONE || sqlite3_changes(db) == 0) {
        goto error_reparacion;
    }
    sqlite3_finalize(stmt);
    stmt = NULL;
    if (operario_actual[0] != '\0') {
        if (sqlite3_prepare_v2(db, "UPDATE estaciones SET operario = NULL, riego_inicio = NULL, riego_fin = NULL, caudal = 0.0 WHERE id = ?;", -1, &stmt, NULL) != SQLITE_OK) {
            goto error_reparacion;
        }
        sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) != SQLITE_DONE) {
            goto error_reparacion;
        }
        sqlite3_finalize(stmt);
        stmt = NULL;
        if (strcmp(operario_actual, "CENTRAL") != 0 && strcmp(operario_actual, "MANUAL_WS") != 0) {
            char resumen[512];
            snprintf(resumen, sizeof(resumen), "%s#%s#FIN_RIEGO (Recuperado tras averia, Vol: %.2f L, Tiempo: %d s)", operario_actual, id_estacion, volumen_actual, duracion_actual);
            if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", resumen) != 0) {
                goto error_reparacion;
            }
        }
    }
    if (sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) != SQLITE_OK) {
        goto error_reparacion;
    }
    return 0;

error_reparacion:
    sqlite3_finalize(stmt);
    sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
    return -1;
}

// anota si Kafka confirmó la entrega del mensaje
void confirmar_entrega_kafka(rd_kafka_t *rk, const rd_kafka_message_t *mensaje, void *opaque) {
    (void)rk;
    (void)opaque;
    if (mensaje->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        error_entrega_kafka = 1;
    }
}

// reintenta publicar en Kafka los mensajes guardados en SQLite
void *hilo_publicador_pendientes(void *arg) {
    char *brokers = (char *)arg;
    char errstr[512];
    rd_kafka_conf_t *conf = rd_kafka_conf_new();
    if (rd_kafka_conf_set(conf, "bootstrap.servers", brokers, errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK || // acks=all e idempotencia: Kafka confirma antes de dar por bueno y no duplica si reintento
        rd_kafka_conf_set(conf, "acks", "all", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK ||
        rd_kafka_conf_set(conf, "enable.idempotence", "true", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        fprintf(stderr, "[KAFKA] No se pudo configurar el publicador de salida: %s\n", errstr);
        rd_kafka_conf_destroy(conf);
        return NULL;
    }
    rd_kafka_conf_set_dr_msg_cb(conf, confirmar_entrega_kafka);
    rd_kafka_t *producer = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
    if (producer == NULL) {
        fprintf(stderr, "[KAFKA] No se pudo crear el publicador de salida: %s\n", errstr);
        return NULL;
    }
    while (1) {
        sqlite3 *db = NULL;
        sqlite3_stmt *stmt = NULL;
        sqlite3_int64 id = 0;
        char topic_nombre[128] = "";
        char payload[1024] = "";
        int encontrado = 0;
        if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
            sqlite3_busy_timeout(db, 3000);
            if (sqlite3_prepare_v2(db, "SELECT id, topic, payload FROM kafka_outbox WHERE entregado = 0 ORDER BY id LIMIT 1;", -1, &stmt, NULL) == SQLITE_OK && sqlite3_step(stmt) == SQLITE_ROW) {
                id = sqlite3_column_int64(stmt, 0);
                const unsigned char *nombre = sqlite3_column_text(stmt, 1);
                const unsigned char *contenido = sqlite3_column_text(stmt, 2);
                if (nombre != NULL && contenido != NULL) {
                    snprintf(topic_nombre, sizeof(topic_nombre), "%s", (const char *)nombre);
                    snprintf(payload, sizeof(payload), "%s", (const char *)contenido);
                    encontrado = 1;
                }
            }
            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
        if (!encontrado) {
            usleep(200000); // reviso la cola cada 0,2 s para que las respuestas salgan antes
            continue;
        }
        rd_kafka_topic_t *topic = rd_kafka_topic_new(producer, topic_nombre, NULL);
        if (topic == NULL) {
            sleep(1);
            continue;
        }
        error_entrega_kafka = 0;
        int producido = rd_kafka_produce(topic, RD_KAFKA_PARTITION_UA, RD_KAFKA_MSG_F_COPY, // produce + flush: solo marco entregado=1 si Kafka confirma; si falla, se reintenta al segundo
                                         payload, strlen(payload), NULL, 0, NULL);
        int vaciado = RD_KAFKA_RESP_ERR__FAIL;
        if (producido == 0) {
            vaciado = rd_kafka_flush(producer, 5000);
        }
        rd_kafka_topic_destroy(topic);
        if (producido == 0 && vaciado == RD_KAFKA_RESP_ERR_NO_ERROR && !error_entrega_kafka) {
            if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                sqlite3_busy_timeout(db, 3000);
                if (sqlite3_prepare_v2(db, "UPDATE kafka_outbox SET entregado = 1 WHERE id = ?;", -1, &stmt, NULL) == SQLITE_OK) {
                    sqlite3_bind_int64(stmt, 1, id);
                    if (sqlite3_step(stmt) != SQLITE_DONE) {
                        fprintf(stderr, "No se pudo marcar el mensaje Kafka como entregado.\n");
                    }
                }
                sqlite3_finalize(stmt);
                sqlite3_close(db);
            }
        } else {
            fprintf(stderr, "[KAFKA] Entrega pendiente; el mensaje permanece guardado en SQLite para reintento.\n");
            sleep(1);
        }
    }
    return NULL;
}

// marca como desconectadas las estaciones que dejaron de enviar latidos
void *hilo_vigilancia_monitores(void *arg) {
    (void)arg;
    while (1) {
        sleep(1);
        sqlite3 *db = NULL;
        if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
            sqlite3_busy_timeout(db, 2000);
            // las que tienen las claves revocadas no cuentan: siguen fuera de servicio
            const char *condicion = "estado != 'DESCONECTADA' AND bloqueo_clave = 0 AND (ultimo_latido IS NULL OR CAST(strftime('%s','now') AS INTEGER) - ultimo_latido >= 15)";
            char sql[768];
            char ids[64][128];
            int cantidad = 0;
            sqlite3_stmt *stmt = NULL;
            // primero miro cuáles se van a desconectar para avisar y auditarlo
            snprintf(sql, sizeof(sql), "SELECT id FROM estaciones WHERE %s;", condicion);
            if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
                while (cantidad < 64 && sqlite3_step(stmt) == SQLITE_ROW) {
                    snprintf(ids[cantidad++], sizeof(ids[0]), "%s", (const char *)sqlite3_column_text(stmt, 0));
                }
            }
            sqlite3_finalize(stmt);
            snprintf(sql, sizeof(sql), "UPDATE estaciones SET estado_pre_desconexion = CASE WHEN estado = 'DESCONECTADA' THEN estado_pre_desconexion ELSE estado END, estado = 'DESCONECTADA', caudal = 0.0 WHERE %s;", condicion); // 15 s sin latido del Monitor => DESCONECTADA (guardo el estado anterior para restaurarlo)
            if (sqlite3_exec(db, sql, NULL, NULL, NULL) != SQLITE_OK) {
                fprintf(stderr, "[CENTRAL] No se pudieron actualizar los estados por vencimiento de latido.\n");
                cantidad = 0;
            }
            sqlite3_close(db);
            for (int i = 0; i < cantidad; i++) {
                printf(">>> WS %s no disponible (15 s sin latidos). Estacion DESCONECTADA <<<\n", ids[i]);
                auditar("CENTRAL", "VIGILANCIA", NULL, "CAMBIO_ESTADO", ids[i], "ERROR", "WS no disponible: 15 s sin latidos del Monitor, pasa a DESCONECTADA");
            }
        }
    }
    return NULL;
}

// limpia el texto que manda WM_W para que no rompa el json ni el panel
void limpiar_texto(const char *texto, char *destino, size_t tam) {
    size_t j = 0;
    for (size_t i = 0; texto != NULL && texto[i] != '\0' && j + 1 < tam; i++) {
        unsigned char c = (unsigned char)texto[i];
        if (c < 0x20 || c == '"' || c == '\\') {
            c = ' ';
        }
        destino[j++] = (char)c;
    }
    destino[j] = '\0';
}

// hilo de alertas de clima (#34): cada segundo mira la tabla alertas y para o reactiva estaciones
// si está regando termina el riego y después queda fuera de servicio
void *hilo_alertas_clima(void *arg) {
    (void)arg;
    char error_clima_anterior[256] = ""; // último error de OpenWeather que avisó WM_W
    while (1) {
        sleep(1);
        sqlite3 *db = NULL;
        if (sqlite3_open("db_data/water_management.db", &db) != SQLITE_OK) {
            sqlite3_close(db);
            continue;
        }
        sqlite3_busy_timeout(db, 2000);
        // si WM_W no puede consultar el clima lo enseño aquí también (solo cuando cambia)
        char error_clima[256] = "";
        sqlite3_stmt *stmt_error = NULL;
        if (sqlite3_prepare_v2(db, "SELECT error FROM clima WHERE error IS NOT NULL ORDER BY fecha_hora DESC LIMIT 1;", -1, &stmt_error, NULL) == SQLITE_OK &&
            sqlite3_step(stmt_error) == SQLITE_ROW && sqlite3_column_text(stmt_error, 0) != NULL) {
            limpiar_texto((const char *)sqlite3_column_text(stmt_error, 0), error_clima, sizeof(error_clima));
        }
        sqlite3_finalize(stmt_error);
        if (strcmp(error_clima, error_clima_anterior) != 0) {
            if (error_clima[0] != '\0') {
                printf("[CLIMA] %s\n", error_clima);
            } else {
                printf("[CLIMA] WM_W vuelve a recibir el clima de OpenWeather.\n");
            }
            snprintf(error_clima_anterior, sizeof(error_clima_anterior), "%s", error_clima);
        }
        char ids[64][128];
        char estados[64][32];
        char motivos[64][256];
        int aplicar[64]; // 1 = alerta que aplico, 0 = cancelada
        int cantidad = 0;
        int ok = sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) == SQLITE_OK;
        const char *consultas[2] = {
            // estaciones con alerta que hay que parar o marcar
            "SELECT e.id, e.estado, a.motivo, a.ciudad FROM estaciones e JOIN alertas a ON a.id_ws = e.id "
            "WHERE e.estado = 'DISPONIBLE' OR (e.bloqueo_clima = 0 AND (e.estado IN ('REGANDO', 'FUGA') "
            "OR (e.estado = 'DESCONECTADA' AND e.estado_pre_desconexion != 'FUERA_SERVICIO')));",
            // estaciones que paró el clima y ya no tienen alerta
            "SELECT e.id, e.estado, '', '' FROM estaciones e WHERE e.bloqueo_clima = 1 "
            "AND NOT EXISTS (SELECT 1 FROM alertas a WHERE a.id_ws = e.id);"
        };
        for (int c = 0; c < 2 && ok; c++) {
            sqlite3_stmt *stmt = NULL;
            if (sqlite3_prepare_v2(db, consultas[c], -1, &stmt, NULL) != SQLITE_OK) {
                ok = 0;
                break;
            }
            while (cantidad < 64 && sqlite3_step(stmt) == SQLITE_ROW) {
                const unsigned char *id = sqlite3_column_text(stmt, 0);
                const unsigned char *estado = sqlite3_column_text(stmt, 1);
                char motivo[120];
                char ciudad[120];
                if (id == NULL || estado == NULL) {
                    continue;
                }
                limpiar_texto((const char *)sqlite3_column_text(stmt, 2), motivo, sizeof(motivo));
                limpiar_texto((const char *)sqlite3_column_text(stmt, 3), ciudad, sizeof(ciudad));
                snprintf(ids[cantidad], sizeof(ids[0]), "%s", (const char *)id);
                snprintf(estados[cantidad], sizeof(estados[0]), "%s", (const char *)estado);
                snprintf(motivos[cantidad], sizeof(motivos[0]), "%s en %s", motivo, ciudad);
                aplicar[cantidad] = c == 0;
                cantidad++;
            }
            sqlite3_finalize(stmt);
        }
        for (int i = 0; i < cantidad && ok; i++) {
            const char *sql;
            char orden[256];
            if (aplicar[i]) {
                sql = "UPDATE estaciones SET bloqueo_clima = 1, estado = CASE WHEN estado = 'DISPONIBLE' THEN 'FUERA_SERVICIO' ELSE estado END, estado_pre_desconexion = CASE WHEN estado = 'DESCONECTADA' AND operario IS NULL AND estado_pre_desconexion = 'DISPONIBLE' THEN 'FUERA_SERVICIO' ELSE estado_pre_desconexion END WHERE id = ?;";
                snprintf(orden, sizeof(orden), "%s#ALERTA_CLIMA", ids[i]);
            } else {
                sql = "UPDATE estaciones SET bloqueo_clima = 0, estado = CASE WHEN estado = 'FUERA_SERVICIO' THEN 'DISPONIBLE' ELSE estado END, estado_pre_desconexion = CASE WHEN estado = 'DESCONECTADA' AND estado_pre_desconexion = 'FUERA_SERVICIO' THEN 'DISPONIBLE' ELSE estado_pre_desconexion END WHERE id = ?;";
                snprintf(orden, sizeof(orden), "%s#ACTIVAR_ESTACION", ids[i]);
            }
            sqlite3_stmt *stmt = NULL;
            ok = sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK;
            if (ok) {
                sqlite3_bind_text(stmt, 1, ids[i], -1, SQLITE_TRANSIENT);
                ok = sqlite3_step(stmt) == SQLITE_DONE;
            }
            sqlite3_finalize(stmt);
            if (ok) {
                ok = guardar_mensaje_pendiente(db, "wm_ordenes_ws", orden) == 0; // la orden se guarda junto con el cambio de estado
            }
        }
        if (cantidad > 0 && ok && sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) == SQLITE_OK) {
            for (int i = 0; i < cantidad; i++) {
                char info[512];
                char detalle[512];
                if (aplicar[i] && strcmp(estados[i], "DISPONIBLE") == 0) {
                    snprintf(info, sizeof(info), "Alerta de clima en %s (%s): FUERA_SERVICIO", ids[i], motivos[i]);
                    snprintf(detalle, sizeof(detalle), "Alerta de clima (%s): fuera de servicio", motivos[i]);
                } else if (aplicar[i] && strcmp(estados[i], "REGANDO") == 0) {
                    snprintf(info, sizeof(info), "Alerta de clima en %s (%s): termina el riego y queda FUERA_SERVICIO", ids[i], motivos[i]);
                    snprintf(detalle, sizeof(detalle), "Alerta de clima (%s): el riego en curso termina y despues queda fuera de servicio", motivos[i]);
                } else if (aplicar[i]) {
                    snprintf(info, sizeof(info), "Alerta de clima en %s (%s): esta en %s, quedara FUERA_SERVICIO", ids[i], motivos[i], estados[i]);
                    snprintf(detalle, sizeof(detalle), "Alerta de clima (%s) con la estacion en %s: quedara fuera de servicio", motivos[i], estados[i]);
                } else if (strcmp(estados[i], "FUERA_SERVICIO") == 0) {
                    snprintf(info, sizeof(info), "Alerta de clima cancelada en %s: vuelve a DISPONIBLE", ids[i]);
                    snprintf(detalle, sizeof(detalle), "Alerta de clima cancelada: vuelve a estar disponible");
                } else {
                    snprintf(info, sizeof(info), "Alerta de clima cancelada en %s (sigue en %s)", ids[i], estados[i]);
                    snprintf(detalle, sizeof(detalle), "Alerta de clima cancelada; la estacion sigue en %s", estados[i]);
                }
                printf("[CLIMA] %s\n", info);
                guardar_ultima_peticion(info);
                if (aplicar[i]) {
                    auditar("CENTRAL", "CLIMA", NULL, "BLOQUEO", ids[i], "OK", detalle);
                } else {
                    auditar("CENTRAL", "CLIMA", NULL, "ACTIVACION", ids[i], "OK", detalle);
                }
            }
        } else {
            sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL); // si no hubo cambios o falló, lo vuelvo a mirar en 1 s
        }
        sqlite3_close(db);
    }
    return NULL;
}

// procesa las peticiones y los eventos recibidos desde Kafka
void *hilo_consumidor_kafka(void *arg) {
    char *ip_kafka = (char *)arg;
    char errstr[512];

    // CONSUMIDOR Kafka
    rd_kafka_conf_t *conf_cons = rd_kafka_conf_new();
    rd_kafka_conf_set(conf_cons, "bootstrap.servers", ip_kafka, errstr, sizeof(errstr));
    rd_kafka_conf_set(conf_cons, "group.id", "grupo_central", errstr, sizeof(errstr));
    rd_kafka_conf_set(conf_cons, "enable.auto.commit", "false", errstr, sizeof(errstr)); // commit manual: confirmo el offset solo cuando ya guardé el resultado en la BD, así no pierdo eventos si Central cae
    rd_kafka_conf_set(conf_cons, "auto.offset.reset", "earliest", errstr, sizeof(errstr));
    // igual que en el FO: si Central se reinicia, Kafka libera su grupo a los 6 s y vuelve a consumir antes
    rd_kafka_conf_set(conf_cons, "session.timeout.ms", "6000", errstr, sizeof(errstr));
    rd_kafka_conf_set(conf_cons, "heartbeat.interval.ms", "2000", errstr, sizeof(errstr));

    rd_kafka_t *rk_consumer = rd_kafka_new(RD_KAFKA_CONSUMER, conf_cons, errstr, sizeof(errstr));
    rd_kafka_poll_set_consumer(rk_consumer);
    rd_kafka_topic_partition_list_t *topics = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(topics, "wm_peticiones", RD_KAFKA_PARTITION_UA);
    rd_kafka_subscribe(rk_consumer, topics);
    rd_kafka_topic_partition_list_destroy(topics);

    printf("[KAFKA] Hilo iniciado. Escuchando peticiones y eventos en wm_peticiones...\n");

    while (1) {
        rd_kafka_message_t *rkmessage = rd_kafka_consumer_poll(rk_consumer, 1000);
        int procesado_ok = 0;

        if (rkmessage && !rkmessage->err) {
            procesado_ok = 1;
            char payload[1024];
            snprintf(payload, sizeof(payload), "%.*s", (int)rkmessage->len, (char *)rkmessage->payload);
            payload[strcspn(payload, "\r\n")] = '\0';

            // lo que manda el Engine tiene que venir cifrado (ENC#id#...); lo del FO va en claro
            char id_kafka[128] = "";
            if (strncmp(payload, "ENC#", 4) == 0) {
                if (descifrar_trama_estacion(payload, sizeof(payload), id_kafka, sizeof(id_kafka), NULL) != 0) {
                    payload[0] = '\0'; // no se entiende: lo descarto sin tocar nada
                }
            } else if (strncmp(payload, "TELEMETRIA#", 11) == 0 || strncmp(payload, "FIN_RIEGO#", 10) == 0 ||
                       strstr(payload, "#INICIO_RIEGO#") != NULL) {
                printf(">>> Mensaje del Engine sin cifrar rechazado: %s <<<\n", payload);
                auditar("WS", "", NULL, "MENSAJE_RECHAZADO", "CENTRAL", "ERROR", "Mensaje del Engine por Kafka sin cifrar");
                payload[0] = '\0';
            }

            char *campo1 = strtok(payload, "#");
            char *campo2 = strtok(NULL, "#");
            char *campo3 = strtok(NULL, "#");
            char *campo4 = strtok(NULL, "#");
            char *campo5 = strtok(NULL, "#");

            if (campo1 && campo2) {
                // caso A: Telemetría en tiempo real enviada por WM_WS_E (TELEMETRIA#ID_EST#CAUDAL_LPM#VOLUMEN_L)
                if (strcmp(campo1, "TELEMETRIA") == 0 && campo3 && campo4) {
                    printf("[TELEMETRIA %s] Caudal actual: %s L/min | Volumen acumulado: %s L\n",
                           campo2, campo3, campo4);

                    sqlite3 *db;
                    if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                        sqlite3_busy_timeout(db, 2000);
                        int transaccion_ok = sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) == SQLITE_OK;
                        sqlite3_stmt *stmt_tel = NULL;
                        if (transaccion_ok && sqlite3_prepare_v2(db, "UPDATE estaciones SET caudal = ?, volumen = ? WHERE id = ?;", -1, &stmt_tel, NULL) == SQLITE_OK) {
                            sqlite3_bind_double(stmt_tel, 1, atof(campo3));
                            sqlite3_bind_double(stmt_tel, 2, atof(campo4));
                            sqlite3_bind_text(stmt_tel, 3, campo2, -1, SQLITE_TRANSIENT);
                            if (sqlite3_step(stmt_tel) != SQLITE_DONE) {
                                transaccion_ok = 0;
                            }
                        } else {
                            transaccion_ok = 0;
                        }
                        sqlite3_finalize(stmt_tel);
                        sqlite3_stmt *stmt = NULL;
                        int consulta_operario_ok = transaccion_ok && sqlite3_prepare_v2(db, "SELECT operario FROM estaciones WHERE id = ?;", -1, &stmt, NULL) == SQLITE_OK;
                        if (consulta_operario_ok) {
                            sqlite3_bind_text(stmt, 1, campo2, -1, SQLITE_TRANSIENT);
                            int paso_operario = sqlite3_step(stmt);
                            if (paso_operario == SQLITE_ROW) {
                                const unsigned char *operario = sqlite3_column_text(stmt, 0);
                                if (operario != NULL && strcmp((const char *)operario, "CENTRAL") != 0 &&
                                    strcmp((const char *)operario, "MANUAL_WS") != 0) {
                                    char mensaje_fo[256];
                                    snprintf(mensaje_fo, sizeof(mensaje_fo), "%s#%s#TELEMETRIA#%s#%s",
                                             (const char *)operario, campo2, campo3, campo4);
                                    if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", mensaje_fo) != 0) {
                                        transaccion_ok = 0;
                                    }
                                }
                            } else transaccion_ok = 0;
                        } else {
                            transaccion_ok = 0;
                        }
                        sqlite3_finalize(stmt);
                        if (transaccion_ok) {
                            if (sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) != SQLITE_OK) {
                                sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
                                procesado_ok = 0;
                            }
                        } else {
                            sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
                            fprintf(stderr, "[CENTRAL] Telemetría no guardada; el offset Kafka se volverá a leer.\n");
                            procesado_ok = 0;
                        }
                        sqlite3_close(db);
                    } else {
                        procesado_ok = 0;
                    }
                }
                else if (strcmp(campo2, "INICIO_RIEGO") == 0 && campo3 && strcmp(campo3, "MANUAL_WS") == 0) {
                    sqlite3 *db = NULL;
                    if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                        sqlite3_busy_timeout(db, 2000);
                        int inicio_guardado = sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) == SQLITE_OK;
                        sqlite3_stmt *stmt = NULL;
                        const char *sql = "UPDATE estaciones SET estado = 'REGANDO', caudal = 0.0, volumen = 0.0, operario = 'MANUAL_WS', riego_inicio = CAST(strftime('%s','now') AS INTEGER), riego_fin = NULL WHERE id = ? AND estado = 'DISPONIBLE';";
                        if (inicio_guardado && sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
                            sqlite3_bind_text(stmt, 1, campo1, -1, SQLITE_TRANSIENT);
                            inicio_guardado = sqlite3_step(stmt) == SQLITE_DONE && sqlite3_changes(db) > 0;
                        } else {
                            inicio_guardado = 0;
                        }
                        sqlite3_finalize(stmt);
                        if (inicio_guardado) {
                            if (sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) != SQLITE_OK) {
                                sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
                                procesado_ok = 0;
                            }
                        } else {
                            sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
                            procesado_ok = 0;
                        }
                        sqlite3_close(db);
                    } else {
                        procesado_ok = 0;
                    }
                }
                // caso B: Fin de riego enviado por WM_WS_E (FIN_RIEGO#ID_EST#VOLUMEN_L#DURACION_S)
                else if (strcmp(campo1, "FIN_RIEGO") == 0) {
                    if (finalizar_riego_central(campo2, campo3, campo4, campo5) != 0) {
                        fprintf(stderr, "[CENTRAL] No se pudo cerrar el riego; se conservará el evento para reintento.\n");
                        procesado_ok = 0;
                    } else {
                        printf("[CENTRAL] Fin de riego recibido para %s.\n", campo2);
                        char detalle[256];
                        snprintf(detalle, sizeof(detalle), "Fin de riego (causa %s, %s L, %s s)",
                                 campo5 ? campo5 : "NORMAL", campo3 ? campo3 : "0", campo4 ? campo4 : "0");
                        auditar("WS", campo2, NULL, "FIN_RIEGO", campo2, "OK", detalle);
                    }
                }
                else if (strcmp(campo2, "LISTAR") == 0) {
                    sqlite3 *db;
                    int cantidad = 0;
                    if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                        sqlite3_busy_timeout(db, 2000);
                        sqlite3_stmt *stmt = NULL;
                        const char *sql_lista = "SELECT id, ubicacion, estado FROM estaciones WHERE estado = 'DISPONIBLE' ORDER BY id;";
                        int lista_ok = sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) == SQLITE_OK;
                        if (lista_ok && sqlite3_prepare_v2(db, sql_lista, -1, &stmt, NULL) == SQLITE_OK) {
                            int paso_lista = SQLITE_OK;
                            while ((paso_lista = sqlite3_step(stmt)) == SQLITE_ROW) {
                                char id[128];
                                char ubicacion[256];
                                char estado[64];
                                const unsigned char *v_id = sqlite3_column_text(stmt, 0);
                                const unsigned char *v_ubicacion = sqlite3_column_text(stmt, 1);
                                const unsigned char *v_estado = sqlite3_column_text(stmt, 2);
                                const char *id_texto = "";
                                const char *ubicacion_texto = "";
                                const char *estado_texto = "";
                                if (v_id != NULL) {
                                    id_texto = (const char *)v_id;
                                }
                                if (v_ubicacion != NULL) {
                                    ubicacion_texto = (const char *)v_ubicacion;
                                }
                                if (v_estado != NULL) {
                                    estado_texto = (const char *)v_estado;
                                }
                                snprintf(id, sizeof(id), "%s", id_texto);
                                snprintf(ubicacion, sizeof(ubicacion), "%s", ubicacion_texto);
                                snprintf(estado, sizeof(estado), "%s", estado_texto);
                                char respuesta_lista[512];
                                snprintf(respuesta_lista, sizeof(respuesta_lista), "%s#LISTA#%s#%s#%s",
                                         campo1, id, ubicacion, estado);
                                if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", respuesta_lista) != 0) {
                                    lista_ok = 0;
                                }
                                cantidad++;
                            }
                            if (paso_lista != SQLITE_DONE) {
                                lista_ok = 0;
                            }
                        } else {
                            lista_ok = 0;
                        }
                        sqlite3_finalize(stmt);
                        char fin_lista[128];
                        snprintf(fin_lista, sizeof(fin_lista), "%s#LISTA_FIN#%d", campo1, cantidad);
                        if (lista_ok && guardar_mensaje_pendiente(db, "wm_respuestas_fo", fin_lista) == 0) {
                            if (sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) != SQLITE_OK) {
                                sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
                                lista_ok = 0;
                            }
                        } else {
                            sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
                            lista_ok = 0;
                        }
                        sqlite3_close(db);
                        if (!lista_ok) {
                            procesado_ok = 0;
                        } else {
                            auditar("FO", campo1, campo3, "LISTAR", "", "OK", "Consulta de estaciones disponibles"); // campo3 = ip del FO
                        }
                    }
                    else {
                        procesado_ok = 0;
                    }
                }
                // caso C: Solicitud normal de un Operario (ID_OPERARIO#ID_ESTACION#SEGUNDOS)
                else {
                    char *id_operario = campo1;
                    char *id_estacion = campo2;
                    int segundos_riego = leer_segundos_riego(campo3); // si los segundos no valen se deniega
                    printf("\n[KAFKA] Peticion de riego recibida: Operario %s -> Estacion %s (%d s)\n", id_operario, id_estacion, segundos_riego);
                    sqlite3 *db = NULL;
                    sqlite3_stmt *stmt = NULL;

                    if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                        sqlite3_busy_timeout(db, 2000);
                        int operario_autorizado = 0;
                        const char *resultado_fo = NULL; // lo que le contesto al FO, para guardarlo en operarios
                        int consulta_operario_ok = sqlite3_prepare_v2(db, "SELECT 1 FROM operarios WHERE id = ?;", -1, &stmt, NULL) == SQLITE_OK;
                        if (consulta_operario_ok) {
                            sqlite3_bind_text(stmt, 1, id_operario, -1, SQLITE_TRANSIENT);
                            int paso = sqlite3_step(stmt);
                            if (paso == SQLITE_ROW) {
                                operario_autorizado = 1;
                            }
                            else if (paso != SQLITE_DONE) {
                                consulta_operario_ok = 0;
                            }
                        }
                        sqlite3_finalize(stmt);
                        stmt = NULL;

                        if (!consulta_operario_ok) {
                            procesado_ok = 0;
                        } else if (!operario_autorizado) {
                            char msg_error[256];
                            snprintf(msg_error, sizeof(msg_error), "%s#%s#ERROR_OPERARIO", id_operario, id_estacion);
                            if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", msg_error) != 0) {
                                procesado_ok = 0;
                            }
                            printf("[CENTRAL] Peticion rechazada: el operario %s no esta registrado.\n", id_operario);
                        } else {
                            char estado_texto[64] = "";
                            int estacion_existe = 0;
                            int consulta_estacion_ok = sqlite3_prepare_v2(db, "SELECT estado FROM estaciones WHERE id = ?;", -1, &stmt, NULL) == SQLITE_OK;
                            if (consulta_estacion_ok) {
                                sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
                                int paso = sqlite3_step(stmt);
                                if (paso == SQLITE_ROW) {
                                    const unsigned char *estado = sqlite3_column_text(stmt, 0);
                                    if (estado != NULL) {
                                        snprintf(estado_texto, sizeof(estado_texto), "%s", (const char *)estado);
                                    }
                                    estacion_existe = 1;
                                } else if (paso != SQLITE_DONE) {
                                    consulta_estacion_ok = 0;
                                }
                            }
                            sqlite3_finalize(stmt);
                            stmt = NULL;
                            if (!consulta_estacion_ok) {
                                procesado_ok = 0;
                            } else if (!estacion_existe) {
                                char msg_error[256];
                                snprintf(msg_error, sizeof(msg_error), "%s#%s#ERROR_NO_EXISTE", id_operario, id_estacion);
                                resultado_fo = "ERROR_NO_EXISTE";
                                if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", msg_error) != 0) {
                                    procesado_ok = 0;
                                }
                            } else if (strcmp(estado_texto, "DISPONIBLE") == 0) {
                                char mensaje_orden[256];
                                char mensaje_fo[256];
                                int autorizado = segundos_riego > 0 && sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) == SQLITE_OK;
                                sqlite3_stmt *stmt_update = NULL;
                                if (autorizado && sqlite3_prepare_v2(db,
                                    "UPDATE estaciones SET estado = 'REGANDO', caudal = 0.0, volumen = 0.0, operario = ?, riego_inicio = CAST(strftime('%s','now') AS INTEGER), riego_fin = NULL WHERE id = ? AND estado = 'DISPONIBLE' AND incidencia IS NULL AND NOT EXISTS (SELECT 1 FROM alertas WHERE alertas.id_ws = estaciones.id);", // el WHERE estado='DISPONIBLE' hace de cerrojo: si dos operarios piden a la vez, solo uno modifica la fila; con alerta de clima o con las claves sin coincidir no se autoriza
                                    -1, &stmt_update, NULL) == SQLITE_OK) {
                                    sqlite3_bind_text(stmt_update, 1, id_operario, -1, SQLITE_TRANSIENT);
                                    sqlite3_bind_text(stmt_update, 2, id_estacion, -1, SQLITE_TRANSIENT);
                                    autorizado = sqlite3_step(stmt_update) == SQLITE_DONE && sqlite3_changes(db) > 0;
                                } else {
                                    autorizado = 0;
                                }
                                sqlite3_finalize(stmt_update);
                                if (autorizado) {
                                    snprintf(mensaje_orden, sizeof(mensaje_orden), "%s#INICIAR_RIEGO#%s#%d", id_estacion, id_operario, segundos_riego); // orden al Engine y respuesta al FO van en la misma transacción: salen las dos o ninguna
                                    snprintf(mensaje_fo, sizeof(mensaje_fo), "%s#%s#AUTORIZADO", id_operario, id_estacion);
                                    if (guardar_mensaje_pendiente(db, "wm_ordenes_ws", mensaje_orden) == 0 &&
                                        guardar_mensaje_pendiente(db, "wm_respuestas_fo", mensaje_fo) == 0 &&
                                        sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) == SQLITE_OK) {
                                        char info[256];
                                        snprintf(info, sizeof(info), "Operario %s solicitó %s -> AUTORIZADO (%d s)", id_operario, id_estacion, segundos_riego);
                                        guardar_ultima_peticion(info);
                                        resultado_fo = "AUTORIZADO";
                                    } else {
                                        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
                                        procesado_ok = 0;
                                    }
                                } else {
                                    sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
                                    char mensaje_denegado[256];
                                    snprintf(mensaje_denegado, sizeof(mensaje_denegado), "%s#%s#DENEGADO", id_operario, id_estacion);
                                    resultado_fo = "DENEGADO";
                                    if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", mensaje_denegado) != 0) {
                                        procesado_ok = 0;
                                    }
                                }
                            } else if (strcmp(estado_texto, "REGANDO") == 0) {
                                char operario_actual[128] = "";
                                int consulta_actual_ok = sqlite3_prepare_v2(db, "SELECT operario FROM estaciones WHERE id = ?;", -1, &stmt, NULL) == SQLITE_OK;
                                if (consulta_actual_ok) {
                                    sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
                                    int paso = sqlite3_step(stmt);
                                    if (paso == SQLITE_ROW) {
                                        const unsigned char *operario = sqlite3_column_text(stmt, 0);
                                        if (operario != NULL) {
                                            snprintf(operario_actual, sizeof(operario_actual), "%s", (const char *)operario);
                                        }
                                    } else {
                                        consulta_actual_ok = 0;
                                    }
                                }
                                sqlite3_finalize(stmt);
                                stmt = NULL;
                                if (!consulta_actual_ok) {
                                    procesado_ok = 0;
                                } else if (strcmp(operario_actual, id_operario) == 0) {
                                    char mensaje_autorizado[256];
                                    snprintf(mensaje_autorizado, sizeof(mensaje_autorizado), "%s#%s#AUTORIZADO", id_operario, id_estacion);
                                    resultado_fo = "AUTORIZADO";
                                    if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", mensaje_autorizado) != 0) {
                                        procesado_ok = 0;
                                    }
                                } else {
                                    char mensaje_denegado[256];
                                    snprintf(mensaje_denegado, sizeof(mensaje_denegado), "%s#%s#DENEGADO", id_operario, id_estacion);
                                    resultado_fo = "DENEGADO";
                                    if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", mensaje_denegado) != 0) {
                                        procesado_ok = 0;
                                    }
                                }
                            } else {
                                char mensaje_denegado[256];
                                snprintf(mensaje_denegado, sizeof(mensaje_denegado), "%s#%s#DENEGADO", id_operario, id_estacion);
                                if (guardar_mensaje_pendiente(db, "wm_respuestas_fo", mensaje_denegado) != 0) {
                                    procesado_ok = 0;
                                }
                                resultado_fo = "DENEGADO";
                                char info[256];
                                snprintf(info, sizeof(info), "Operario %s solicitó %s -> DENEGADO (%s)", id_operario, id_estacion, estado_texto);
                                guardar_ultima_peticion(info);
                            }
                        }
                        if (resultado_fo != NULL && procesado_ok) {
                            anotar_peticion_operario(db, id_operario, id_estacion, resultado_fo);
                        }
                        sqlite3_close(db);
                        // auditoría de la petición con la ip del FO (campo4)
                        if (procesado_ok) {
                            const char *resultado_auditoria = resultado_fo;
                            if (resultado_auditoria == NULL) {
                                resultado_auditoria = "ERROR_OPERARIO";
                            }
                            char detalle[256];
                            snprintf(detalle, sizeof(detalle), "Peticion de riego de %d s: %s", segundos_riego, resultado_auditoria);
                            const char *ok_error = "ERROR";
                            if (strcmp(resultado_auditoria, "AUTORIZADO") == 0) {
                                ok_error = "OK";
                            }
                            auditar("FO", id_operario, campo4, "PETICION_RIEGO", id_estacion, ok_error, detalle);
                        }
                    } else {
                        procesado_ok = 0;
                    }
                }
            }
        }
        if (rkmessage) {
            if (!rkmessage->err && procesado_ok) {
                rd_kafka_resp_err_t confirmacion = rd_kafka_commit_message(rk_consumer, rkmessage, 0);
                if (confirmacion != RD_KAFKA_RESP_ERR_NO_ERROR) {
                    fprintf(stderr, "[KAFKA] No se pudo confirmar el offset; el evento se volverá a leer.\n");
                }
            }
            rd_kafka_message_destroy(rkmessage);
        }
    }
    return NULL;
}

// opción 4: revoca las claves de una estación, que queda fuera de servicio hasta que su Monitor se autentique otra vez
// devuelve 1 si se revocaron, 0 si no tenía clave y -1 si falla la BD
int revocar_claves_estacion(sqlite3 *db, const char *id_estacion) {
    sqlite3_stmt *stmt = NULL;
    char operario[128] = "";
    double volumen = 0.0;
    int duracion = 0;
    int tiene_clave = 0;
    if (sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) != SQLITE_OK) {
        return -1;
    }
    const char *consulta = "SELECT e.operario, e.volumen, e.riego_inicio, c.clave_aes IS NOT NULL FROM estaciones e JOIN credenciales c ON c.id_ws = e.id WHERE e.id = ?;";
    if (sqlite3_prepare_v2(db, consulta, -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            if (sqlite3_column_text(stmt, 0) != NULL) {
                snprintf(operario, sizeof(operario), "%s", (const char *)sqlite3_column_text(stmt, 0));
            }
            volumen = sqlite3_column_double(stmt, 1);
            if (sqlite3_column_int64(stmt, 2) > 0) {
                duracion = (int)(time(NULL) - (time_t)sqlite3_column_int64(stmt, 2));
            }
            tiene_clave = sqlite3_column_int(stmt, 3);
        }
    }
    sqlite3_finalize(stmt);
    if (!tiene_clave) {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        return 0;
    }
    // la orden de parada sale cifrada con la clave vieja, antes de borrarla, para que el Engine pare
    char orden[256];
    snprintf(orden, sizeof(orden), "%s#FUERA_SERVICIO#DETENER_RIEGO", id_estacion);
    int ok = guardar_mensaje_pendiente(db, "wm_ordenes_ws", orden) == 0;
    // si regaba para un operario le mando ya el resumen, el FIN_RIEGO del Engine ya no se podrá leer
    if (ok && operario[0] != '\0' && strcmp(operario, "CENTRAL") != 0 && strcmp(operario, "MANUAL_WS") != 0) {
        char resumen[512];
        snprintf(resumen, sizeof(resumen), "%s#%s#FIN_RIEGO (Causa: CLAVES_REVOCADAS, Vol: %.2f L, Tiempo: %d s)",
                 operario, id_estacion, volumen, duracion);
        ok = guardar_mensaje_pendiente(db, "wm_respuestas_fo", resumen) == 0;
    }
    ok = ok && ejecutar_con_id(db, "UPDATE estaciones SET estado = 'FUERA_SERVICIO', estado_pre_desconexion = 'FUERA_SERVICIO', bloqueo_clave = 1, bloqueo_clima = 0, caudal = 0.0, operario = NULL, riego_inicio = NULL, riego_fin = NULL WHERE id = ?;", id_estacion) == 0;
    ok = ok && ejecutar_con_id(db, "UPDATE credenciales SET clave_aes = NULL, token = NULL, token_caduca = NULL WHERE id_ws = ?;", id_estacion) == 0;
    if (ok && sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) == SQLITE_OK) {
        char info[256];
        snprintf(info, sizeof(info), "Claves de %s revocadas: FUERA_SERVICIO hasta que se autentique de nuevo", id_estacion);
        guardar_ultima_peticion(info);
        printf(">> Claves de %s revocadas. Queda FUERA_SERVICIO hasta que su Monitor se autentique de nuevo.\n", id_estacion);
        return 1;
    }
    sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
    return -1;
}

// aplica una orden de Central a una estación (segundos solo para iniciar riego)
int ejecutar_orden_central(sqlite3 *db, int opcion, const char *id_estacion, int segundos) {
    sqlite3_stmt *stmt = NULL;
    const char *sql = NULL;
    char mensaje[256];
    char info[256];
    int codigo;

    if (opcion == 4) {
        return revocar_claves_estacion(db, id_estacion);
    }

    // con alerta de clima no se puede regar ni activar (#34), ni regar si las claves no coinciden; si bloqueo a mano quito la marca del clima
    if (opcion == 1) {
        sql = "UPDATE estaciones SET estado = 'REGANDO', caudal = 0.0, volumen = 0.0, operario = 'CENTRAL', riego_inicio = CAST(strftime('%s','now') AS INTEGER), riego_fin = NULL WHERE id = ? AND estado = 'DISPONIBLE' AND incidencia IS NULL AND NOT EXISTS (SELECT 1 FROM alertas WHERE alertas.id_ws = estaciones.id);";
    } else if (opcion == 2) {
        sql = "UPDATE estaciones SET estado = CASE WHEN estado = 'DESCONECTADA' THEN 'DESCONECTADA' ELSE 'FUERA_SERVICIO' END, estado_pre_desconexion = CASE WHEN estado = 'DESCONECTADA' THEN 'FUERA_SERVICIO' ELSE estado_pre_desconexion END, caudal = 0.0, bloqueo_clima = 0 WHERE id = ?;";
    } else {
        // con las claves revocadas no se activa: tiene que autenticarse antes
        sql = "UPDATE estaciones SET estado = CASE WHEN estado = 'DESCONECTADA' THEN 'DESCONECTADA' ELSE 'DISPONIBLE' END, estado_pre_desconexion = CASE WHEN estado = 'DESCONECTADA' THEN 'DISPONIBLE' ELSE estado_pre_desconexion END WHERE id = ? AND bloqueo_clave = 0 AND (estado = 'FUERA_SERVICIO' OR (estado = 'DESCONECTADA' AND estado_pre_desconexion = 'FUERA_SERVICIO')) AND NOT EXISTS (SELECT 1 FROM alertas WHERE alertas.id_ws = estaciones.id);";
    }

    if (sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) != SQLITE_OK) {
        return -1;
    }
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        return -1;
    }
    sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
    codigo = sqlite3_step(stmt);
    sqlite3_finalize(stmt);
    if (codigo != SQLITE_DONE) {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        return -1;
    }

    int cambios = sqlite3_changes(db);
    if (opcion == 1 && cambios > 0) {
        snprintf(mensaje, sizeof(mensaje), "%s#INICIAR_RIEGO#CENTRAL#%d", id_estacion, segundos);
        if (guardar_mensaje_pendiente(db, "wm_ordenes_ws", mensaje) != 0) {
            sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
            return -1;
        }
    } else if (opcion == 2 && cambios > 0) {
        snprintf(mensaje, sizeof(mensaje), "%s#FUERA_SERVICIO#DETENER_RIEGO", id_estacion);
        if (guardar_mensaje_pendiente(db, "wm_ordenes_ws", mensaje) != 0) {
            sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
            return -1;
        }
    } else if (opcion == 3 && cambios > 0) {
        snprintf(mensaje, sizeof(mensaje), "%s#ACTIVAR_ESTACION", id_estacion);
        if (guardar_mensaje_pendiente(db, "wm_ordenes_ws", mensaje) != 0) {
            sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
            return -1;
        }
    }
    if (sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) != SQLITE_OK) {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        return -1;
    }
    if (cambios > 0) {
        if (opcion == 1) {
            snprintf(info, sizeof(info), "Mando Central inició riego de %d s en %s", segundos, id_estacion);
            printf(">> Orden de riego de %d s enviada a %s (Estado -> REGANDO).\n", segundos, id_estacion);
        } else if (opcion == 2) {
            snprintf(info, sizeof(info), "Mando Central bloqueó %s (FUERA_SERVICIO)", id_estacion);
            printf(">> La estación %s ha sido bloqueada y se ha ordenado detener el riego.\n", id_estacion);
        } else {
            snprintf(info, sizeof(info), "Mando Central activó %s (DISPONIBLE)", id_estacion);
            printf(">> La estación %s vuelve a estar activada.\n", id_estacion);
        }
        guardar_ultima_peticion(info);
    } else {
        printf(">> No se pudo aplicar la opción %d a %s: no está registrada o su estado no lo permite.\n",
               opcion, id_estacion);
    }
    return cambios;
}

// aplica la orden del menú o del panel a una estación o a TODAS y la apunta en la auditoría
// devuelve en cuántas se aplicó (-1 si falla la BD) y en total cuántas se eligieron
int aplicar_orden_central(int opcion, const char *destino, int segundos, const char *id_origen, const char *ip, int *total) {
    const char *acciones[] = {"", "INICIO_RIEGO", "BLOQUEO", "ACTIVACION", "REVOCACION_CLAVES"};
    const char *nombres[] = {"", "iniciar riego", "bloquear", "activar", "revocar claves"};
    char ids[256][128];
    int cantidad = 0;
    int aplicadas = 0;
    int fallos_bd = 0;
    *total = 0;
    if (opcion < 1 || opcion > 4) {
        return -1;
    }
    sqlite3 *db = NULL;
    if (sqlite3_open("db_data/water_management.db", &db) != SQLITE_OK) {
        sqlite3_close(db);
        return -1;
    }
    sqlite3_busy_timeout(db, 2000);
    sqlite3_stmt *stmt = NULL;
    const char *consulta;
    if (strcasecmp(destino, "TODAS") == 0) {
        consulta = "SELECT id FROM estaciones ORDER BY id;";
    } else {
        consulta = "SELECT id FROM estaciones WHERE id = ?;";
    }
    if (sqlite3_prepare_v2(db, consulta, -1, &stmt, NULL) != SQLITE_OK) {
        sqlite3_close(db);
        return -1;
    }
    if (strcasecmp(destino, "TODAS") != 0) {
        sqlite3_bind_text(stmt, 1, destino, -1, SQLITE_TRANSIENT);
    }
    while (cantidad < 256 && sqlite3_step(stmt) == SQLITE_ROW) {
        const unsigned char *id = sqlite3_column_text(stmt, 0);
        if (id) {
            snprintf(ids[cantidad++], sizeof(ids[0]), "%s", (const char *)id);
        }
    }
    sqlite3_finalize(stmt);
    if (cantidad == 0) {
        auditar("CENTRAL", id_origen, ip, acciones[opcion], destino, "ERROR", "Orden rechazada: la estacion no existe");
    }
    for (int i = 0; i < cantidad; i++) {
        int resultado = ejecutar_orden_central(db, opcion, ids[i], segundos);
        char detalle[128];
        if (resultado > 0 && opcion == 1) {
            aplicadas++;
            snprintf(detalle, sizeof(detalle), "Orden %s aplicada (%d s)", nombres[opcion], segundos);
            auditar("CENTRAL", id_origen, ip, acciones[opcion], ids[i], "OK", detalle);
        } else if (resultado > 0) {
            aplicadas++;
            snprintf(detalle, sizeof(detalle), "Orden %s aplicada", nombres[opcion]);
            auditar("CENTRAL", id_origen, ip, acciones[opcion], ids[i], "OK", detalle);
        } else {
            if (resultado < 0) {
                fallos_bd++;
                snprintf(detalle, sizeof(detalle), "Orden %s no aplicada: error en la base de datos", nombres[opcion]);
            } else {
                snprintf(detalle, sizeof(detalle), "Orden %s no aplicada: el estado de la estacion no lo permite", nombres[opcion]);
            }
            auditar("CENTRAL", id_origen, ip, acciones[opcion], ids[i], "ERROR", detalle);
        }
    }
    sqlite3_close(db);
    *total = cantidad;
    if (aplicadas == 0 && fallos_bd > 0) {
        return -1;
    }
    return aplicadas;
}

// lee y ejecuta las opciones del menú de Central
void *hilo_menu_central(void *arg) {
    char *ip_kafka = (char *)arg;
    char entrada[128];
    (void)ip_kafka;

    sleep(1);

    while (1) {
        printf("\n--- MANDO CENTRAL ---\n");
        printf("1. Iniciar Riego Manualmente\n");
        printf("2. Bloquear Estación (Fuera de Servicio)\n");
        printf("3. Activar Estación\n");
        printf("4. Revocar claves de una Estación (queda fuera de servicio)\n");
        printf("Seleccione opción: ");

        if (!fgets(entrada, sizeof(entrada), stdin)) {
            printf("\n[CENTRAL] Sin entrada de teclado: menu de consola desactivado. Las ordenes se dan desde el panel web (Mando de Central).\n");
            return NULL;
        }
        int opcion = atoi(entrada);

        if (opcion >= 1 && opcion <= 4) {
            printf("Introduzca el ID de la estación o TODAS: ");
            char destino[128];
            if (!fgets(destino, sizeof(destino), stdin)) {
                continue;
            }
            destino[strcspn(destino, "\r\n")] = '\0';

            int segundos = 0;
            if (opcion == 1) { // el riego dura lo que diga quien lo pide
                printf("Introduzca los segundos de riego: ");
                char texto_segundos[32];
                if (!fgets(texto_segundos, sizeof(texto_segundos), stdin)) {
                    continue;
                }
                segundos = leer_segundos_riego(texto_segundos);
                if (segundos == 0) {
                    printf(">> Los segundos tienen que ser un numero entero entre 1 y 86400.\n");
                    continue;
                }
            }

            int cantidad = 0;
            int aplicadas = aplicar_orden_central(opcion, destino, segundos, "MENU", NULL, &cantidad);
            if (aplicadas < 0) {
                printf(">> No se pudo acceder a la base de datos.\n");
            } else if (cantidad == 0) {
                printf(">> No se encontró ninguna estación autorizada para ese destino.\n");
            } else {
                printf(">> Acción aplicada a %d de %d estaciones seleccionadas.\n", aplicadas, cantidad);
            }
        } else {
            printf("Opción no válida.\n");
        }
    }
    return NULL;
}

// manda todo aunque write lo envíe a trozos
void enviar_todo(int cli, const char *datos, size_t largo) {
    size_t enviados = 0;
    while (enviados < largo) {
        ssize_t n = write(cli, datos + enviados, largo - enviados);
        if (n <= 0) {
            break;
        }
        enviados += (size_t)n;
    }
}

// responde al navegador con un código http y un json
void responder_json(int cli, int codigo, const char *cabeceras_extra, const char *json) {
    const char *texto = "OK";
    if (codigo == 400) {
        texto = "Bad Request";
    } else if (codigo == 401) {
        texto = "Unauthorized";
    } else if (codigo == 404) {
        texto = "Not Found";
    } else if (codigo == 405) {
        texto = "Method Not Allowed";
    } else if (codigo == 409) {
        texto = "Conflict";
    } else if (codigo == 413) {
        texto = "Payload Too Large";
    } else if (codigo == 500) {
        texto = "Internal Server Error";
    } else if (codigo == 503) {
        texto = "Service Unavailable";
    }
    if (cabeceras_extra == NULL) {
        cabeceras_extra = "";
    }
    char cab[512];
    int hlen = snprintf(cab, sizeof(cab),
                        "HTTP/1.1 %d %s\r\nContent-Type: application/json; charset=utf-8\r\n"
                        "Content-Length: %zu\r\nCache-Control: no-store\r\n%sConnection: close\r\n\r\n",
                        codigo, texto, strlen(json), cabeceras_extra);
    enviar_todo(cli, cab, (size_t)hlen);
    enviar_todo(cli, json, strlen(json));
}

// busca una cabecera sin mirar mayúsculas y copia su valor
int obtener_cabecera(const char *peticion, size_t fin_cabeceras, const char *nombre, char *valor, size_t tam) {
    size_t largo_nombre = strlen(nombre);
    const char *linea = strstr(peticion, "\r\n"); // la primera línea es "MÉTODO RUTA HTTP/1.1"
    while (linea != NULL && (size_t)(linea - peticion) + 2 < fin_cabeceras) {
        linea += 2;
        if (strncasecmp(linea, nombre, largo_nombre) == 0 && linea[largo_nombre] == ':') {
            const char *inicio = linea + largo_nombre + 1;
            while (*inicio == ' ' || *inicio == '\t') {
                inicio++;
            }
            size_t largo = strcspn(inicio, "\r\n");
            while (largo > 0 && (inicio[largo - 1] == ' ' || inicio[largo - 1] == '\t')) {
                largo--;
            }
            if (largo >= tam) {
                return 0; // si es muy largo no lo uso
            }
            memcpy(valor, inicio, largo);
            valor[largo] = '\0';
            return 1;
        }
        linea = strstr(linea, "\r\n");
    }
    return 0;
}

// lee la petición entera (cabeceras y el cuerpo según Content-Length)
// devuelve los bytes leídos, -1 si corta o tarda y -2 si no cabe
int leer_peticion_http(int cli, char *buf, size_t tam, size_t *fin_cabeceras) {
    size_t total = 0;
    char *fin = NULL;
    while (fin == NULL) {
        if (total >= tam - 1) {
            return -2;
        }
        ssize_t n = read(cli, buf + total, tam - 1 - total);
        if (n <= 0) {
            return -1;
        }
        total += (size_t)n;
        buf[total] = '\0';
        fin = strstr(buf, "\r\n\r\n");
    }
    *fin_cabeceras = (size_t)(fin - buf) + 4;
    size_t largo_cuerpo = 0;
    char valor[32];
    if (obtener_cabecera(buf, *fin_cabeceras, "Content-Length", valor, sizeof(valor))) {
        largo_cuerpo = strtoul(valor, NULL, 10);
    }
    if (largo_cuerpo > tam - 1 - *fin_cabeceras) {
        return -2;
    }
    while (total < *fin_cabeceras + largo_cuerpo) {
        ssize_t n = read(cli, buf + total, *fin_cabeceras + largo_cuerpo - total);
        if (n <= 0) {
            return -1;
        }
        total += (size_t)n;
    }
    buf[*fin_cabeceras + largo_cuerpo] = '\0';
    return (int)total;
}

// devuelve dónde empieza el valor de un campo en un json sencillo (o NULL)
const char *buscar_valor_json(const char *json, const char *campo) {
    char clave[64];
    snprintf(clave, sizeof(clave), "\"%s\"", campo);
    const char *p = strstr(json, clave);
    while (p != NULL) {
        const char *q = p + strlen(clave);
        while (*q == ' ' || *q == '\t' || *q == '\r' || *q == '\n') {
            q++;
        }
        if (*q == ':') {
            q++;
            while (*q == ' ' || *q == '\t' || *q == '\r' || *q == '\n') {
                q++;
            }
            return q;
        }
        p = strstr(p + 1, clave); // eso era un valor y no el campo, sigo buscando
    }
    return NULL;
}

// saca el texto de un campo del json, ej {"accion":"BLOQUEAR"}
int extraer_texto_json(const char *json, const char *campo, char *valor, size_t tam) {
    const char *q = buscar_valor_json(json, campo);
    if (q == NULL || *q != '"') {
        return 0;
    }
    q++;
    size_t largo = strcspn(q, "\"\\");
    if (q[largo] != '"' || largo == 0 || largo >= tam) {
        return 0;
    }
    memcpy(valor, q, largo);
    valor[largo] = '\0';
    return 1;
}

// saca un entero del json, ej "segundos": 120 (devuelve 1 si lo encuentra)
int extraer_entero_json(const char *json, const char *campo, long *valor) {
    const char *q = buscar_valor_json(json, campo);
    char *fin = NULL;
    if (q == NULL) {
        return 0;
    }
    long numero = strtol(q, &fin, 10);
    if (fin == q || *fin == '.' || *fin == 'e' || *fin == 'E') {
        return 0; // no es un entero
    }
    *valor = numero;
    return 1;
}

// el ID solo puede tener letras, números, - y _ (igual que en la API)
int id_valido(const char *id) {
    size_t largo = strlen(id);
    if (largo == 0 || largo > 32) {
        return 0;
    }
    for (size_t i = 0; i < largo; i++) {
        unsigned char c = (unsigned char)id[i];
        if (!isalnum(c) && c != '-' && c != '_') {
            return 0;
        }
    }
    return 1;
}

// compara las claves en tiempo constante (con SHA-256) para que no se adivinen por lo que tarda
int misma_clave(const char *a, const char *b) {
    unsigned char resumen_a[SHA256_DIGEST_LENGTH];
    unsigned char resumen_b[SHA256_DIGEST_LENGTH];
    SHA256((const unsigned char *)a, strlen(a), resumen_a);
    SHA256((const unsigned char *)b, strlen(b), resumen_b);
    return CRYPTO_memcmp(resumen_a, resumen_b, SHA256_DIGEST_LENGTH) == 0;
}

// ip del navegador para la auditoría; en Railway (TRUST_PROXY) se coge de X-Forwarded-For
void ip_cliente_http(int cli, const char *peticion, size_t fin_cabeceras, char *ip, size_t tam) {
    char reenviada[512];
    const char *confiar_proxy = getenv("TRUST_PROXY");
    if (confiar_proxy != NULL && confiar_proxy[0] != '\0' &&
        obtener_cabecera(peticion, fin_cabeceras, "X-Forwarded-For", reenviada, sizeof(reenviada))) {
        size_t largo = strspn(reenviada, "0123456789abcdefABCDEF.:");
        if (largo > 0 && largo < tam) {
            memcpy(ip, reenviada, largo);
            ip[largo] = '\0';
            return;
        }
    }
    struct sockaddr_in dir;
    socklen_t largo_dir = sizeof(dir);
    if (getpeername(cli, (struct sockaddr *)&dir, &largo_dir) == 0 &&
        inet_ntop(AF_INET, &dir.sin_addr, ip, (socklen_t)tam) != NULL) {
        return;
    }
    snprintf(ip, tam, "N/A");
}

// POST /api/ordenes: el menú de Central desde el panel, porque en Railway no hay teclado
// cuerpo {"accion": INICIAR_RIEGO|BLOQUEAR|ACTIVAR, "destino": ID|TODAS} y la clave en X-API-Key
void atender_orden_panel(int cli, const char *peticion, size_t fin_cabeceras, const char *ip) {
    const char *clave_panel = getenv("CLAVE_PANEL");
    if (clave_panel == NULL || clave_panel[0] == '\0') {
        responder_json(cli, 503, NULL, "{\"error\":\"El panel no acepta órdenes: falta la variable CLAVE_PANEL en Central\"}");
        return;
    }
    // sin la clave correcta no se acepta nada y queda en la auditoría
    char clave[256];
    if (!obtener_cabecera(peticion, fin_cabeceras, "X-API-Key", clave, sizeof(clave)) || !misma_clave(clave, clave_panel)) {
        printf("[PANEL WEB] Orden rechazada desde %s: falta la clave o no es válida.\n", ip);
        auditar("DESCONOCIDO", "", ip, "AUTENTICACION_FALLIDA", "PANEL", "ERROR", "POST /api/ordenes sin clave valida");
        responder_json(cli, 401, NULL, "{\"error\":\"Falta la cabecera X-API-Key o la clave no es válida\"}");
        return;
    }
    const char *cuerpo = peticion + fin_cabeceras;
    char accion[32] = "";
    char destino[64] = "";
    int opcion = 0;
    if (extraer_texto_json(cuerpo, "accion", accion, sizeof(accion)) &&
        extraer_texto_json(cuerpo, "destino", destino, sizeof(destino))) {
        if (strcmp(accion, "INICIAR_RIEGO") == 0) {
            opcion = 1;
        } else if (strcmp(accion, "BLOQUEAR") == 0) {
            opcion = 2;
        } else if (strcmp(accion, "ACTIVAR") == 0) {
            opcion = 3;
        } else if (strcmp(accion, "REVOCAR") == 0) {
            opcion = 4;
        }
    }
    if (strcasecmp(destino, "TODAS") == 0) {
        snprintf(destino, sizeof(destino), "TODAS");
    }
    if (opcion == 0 || (strcmp(destino, "TODAS") != 0 && !id_valido(destino))) {
        responder_json(cli, 400, NULL, "{\"error\":\"La orden necesita accion (INICIAR_RIEGO, BLOQUEAR, ACTIVAR o REVOCAR) y destino (ID de la estación o TODAS)\"}");
        return;
    }
    // para iniciar riego hay que mandar los segundos
    int segundos = 0;
    char texto_segundos[32] = "";
    if (opcion == 1) {
        long valor = 0;
        if (extraer_entero_json(cuerpo, "segundos", &valor) && valor >= 1 && valor <= 86400) {
            segundos = (int)valor;
        }
        if (segundos == 0) {
            responder_json(cli, 400, NULL, "{\"error\":\"Para iniciar un riego hace falta segundos: un número entero entre 1 y 86400\"}");
            return;
        }
        snprintf(texto_segundos, sizeof(texto_segundos), ",\"segundos\":%d", segundos);
    }
    int total = 0;
    int aplicadas = aplicar_orden_central(opcion, destino, segundos, "PANEL", ip, &total);
    printf("[PANEL WEB] Orden %s para %s desde %s: aplicada en %d de %d estaciones.\n", accion, destino, ip, aplicadas, total);
    if (aplicadas < 0) {
        responder_json(cli, 500, NULL, "{\"error\":\"Error en la base de datos\"}");
    } else if (total == 0) {
        responder_json(cli, 404, NULL, "{\"error\":\"La estación no existe\"}");
    } else {
        int codigo = 200;
        const char *aviso = "";
        if (aplicadas == 0) {
            codigo = 409; // existe pero su estado no deja hacer la orden
            aviso = ",\"error\":\"No se ha aplicado: el estado de la estación no lo permite\"";
        }
        char json[512];
        snprintf(json, sizeof(json), "{\"accion\":\"%s\",\"destino\":\"%s\"%s,\"aplicadas\":%d,\"total\":%d%s}",
                 accion, destino, texto_segundos, aplicadas, total, aviso);
        responder_json(cli, codigo, NULL, json);
    }
}

// responde a una petición HTTP del panel web
void *atender_cliente_http(void *arg) {
    int cli = *(int *)arg;
    free(arg);
    char req[8192];
    size_t fin_cabeceras = 0;
    struct timeval espera = {5, 0}; // si el navegador no termina de mandar en 5 s se cierra
    setsockopt(cli, SOL_SOCKET, SO_RCVTIMEO, &espera, sizeof(espera));
    int n = leer_peticion_http(cli, req, sizeof(req), &fin_cabeceras);
    if (n == -2) {
        responder_json(cli, 413, NULL, "{\"error\":\"La petición es demasiado grande\"}");
    }
    if (n > 0) {
        char metodo[8] = "";
        char ruta[256] = "";
        sscanf(req, "%7s %255s", metodo, ruta);
        ruta[strcspn(ruta, "?")] = '\0';
        if (strcmp(ruta, "/api/ordenes") == 0) {
            if (strcmp(metodo, "POST") == 0) {
                char ip[64];
                ip_cliente_http(cli, req, fin_cabeceras, ip, sizeof(ip));
                atender_orden_panel(cli, req, fin_cabeceras, ip);
            } else {
                responder_json(cli, 405, "Allow: POST\r\n", "{\"error\":\"Las órdenes se envían con POST\"}");
            }
        } else if (strncmp(req, "GET /api/status", 15) == 0) {
            char json[16384];
            char ult_pet[256];
            leer_ultima_peticion(ult_pet, sizeof(ult_pet));
            int len = snprintf(json, sizeof(json),
                               "{\"central\":\"OPERATIVA\",\"ultima_peticion\":\"%s\",\"stations\":[",
                               ult_pet);
            sqlite3 *db = NULL;
            if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                sqlite3_busy_timeout(db, 2000);
                sqlite3_stmt *stmt = NULL;
                const char *sql = "SELECT e.id, e.ubicacion, e.estado, e.caudal, e.volumen, e.operario, a.motivo, a.ciudad, a.temperatura FROM estaciones e LEFT JOIN alertas a ON a.id_ws = e.id ORDER BY e.id;";
                if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) == SQLITE_OK) {
                    int primero = 1;
                    while (sqlite3_step(stmt) == SQLITE_ROW && len < (int)sizeof(json) - 2048) {
                        const char *id = (const char *)sqlite3_column_text(stmt, 0);
                        const char *ubi = (const char *)sqlite3_column_text(stmt, 1);
                        const char *est = (const char *)sqlite3_column_text(stmt, 2);
                        double caudal = sqlite3_column_double(stmt, 3);
                        double vol = sqlite3_column_double(stmt, 4);
                        const char *op = (const char *)sqlite3_column_text(stmt, 5);
                        const char *separador = "";
                        const char *id_texto = "";
                        const char *ubicacion_texto = "";
                        const char *estado_texto = "DESCONECTADA";
                        const char *operario_texto = "";
                        if (!primero) {
                            separador = ",";
                        }
                        if (id != NULL) {
                            id_texto = id;
                        }
                        if (ubi != NULL) {
                            ubicacion_texto = ubi;
                        }
                        if (est != NULL) {
                            estado_texto = est;
                        }
                        if (op != NULL) {
                            operario_texto = op;
                        }
                        // alerta de clima (#34) o null
                        char alerta[640] = "null";
                        const char *motivo = (const char *)sqlite3_column_text(stmt, 6);
                        if (motivo != NULL) {
                            char e_motivo[256];
                            char e_ciudad[256];
                            char temperatura[32] = "null";
                            const char *ciudad = (const char *)sqlite3_column_text(stmt, 7);
                            if (ciudad == NULL) {
                                ciudad = "";
                            }
                            escapar_json(motivo, e_motivo, sizeof(e_motivo));
                            escapar_json(ciudad, e_ciudad, sizeof(e_ciudad));
                            if (sqlite3_column_type(stmt, 8) != SQLITE_NULL) {
                                snprintf(temperatura, sizeof(temperatura), "%.1f", sqlite3_column_double(stmt, 8));
                            }
                            snprintf(alerta, sizeof(alerta), "{\"motivo\":\"%s\",\"ciudad\":\"%s\",\"temperatura\":%s}",
                                     e_motivo, e_ciudad, temperatura);
                        }
                        len += snprintf(json + len, sizeof(json) - len,
                                        "%s{\"id\":\"%s\",\"ubicacion\":\"%s\",\"estado\":\"%s\","
                                        "\"caudal\":%.2f,\"volumen\":%.2f,\"operario\":\"%s\",\"alerta\":%s}",
                                        separador, id_texto, ubicacion_texto, estado_texto,
                                        caudal, vol, operario_texto, alerta);
                        primero = 0;
                    }
                    sqlite3_finalize(stmt);
                }
                sqlite3_close(db);
            }
            len += snprintf(json + len, sizeof(json) - len, "]}");
            char cab[256];
            int hlen = snprintf(cab, sizeof(cab),
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\n"
                                "Content-Length: %d\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n", len);
            write(cli, cab, hlen);
            write(cli, json, len);
        } else {
            FILE *f = fopen("dashboard/index.html", "rb");
            if (!f) {
                f = fopen("index.html", "rb");
            }
            if (f) {
                fseek(f, 0, SEEK_END);
                long fsize = ftell(f);
                fseek(f, 0, SEEK_SET);
                char *html = malloc(fsize);
                if (html) {
                    fread(html, 1, fsize, f);
                    char cab[256];
                    int hlen = snprintf(cab, sizeof(cab),
                                        "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n"
                                        "Content-Length: %ld\r\nConnection: close\r\n\r\n", fsize);
                    write(cli, cab, hlen);
                    write(cli, html, fsize);
                    free(html);
                }
                fclose(f);
            } else {
                const char *err = "404 Not Found";
                char cab[256];
                int hlen = snprintf(cab, sizeof(cab),
                                    "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\n"
                                    "Content-Length: 13\r\nConnection: close\r\n\r\n");
                write(cli, cab, hlen);
                write(cli, err, 13);
            }
        }
    }
    close(cli);
    return NULL;
}

// acepta conexiones del navegador y atiende cada petición
void *hilo_http_panel(void *arg) {
    int puerto_http = *(int *)arg;
    struct sockaddr_in dir_http, dir_cli;
    socklen_t tam_cli;
    int opt = 1;
    s_http = socket(AF_INET, SOCK_STREAM, 0);
    if (s_http == -1) {
        return NULL;
    }
    setsockopt(s_http, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    dir_http.sin_family = AF_INET;
    dir_http.sin_port = htons(puerto_http);
    dir_http.sin_addr.s_addr = INADDR_ANY;
    if (bind(s_http, (struct sockaddr *)&dir_http, sizeof(dir_http)) == -1) {
        perror("Error en bind HTTP");
        close(s_http);
        return NULL;
    }
    listen(s_http, 32);
    printf("[PANEL WEB] Escuchando en http://0.0.0.0:%d\n", puerto_http);
    const char *clave_panel = getenv("CLAVE_PANEL");
    if (clave_panel == NULL || clave_panel[0] == '\0') {
        printf("[PANEL WEB] Aviso: falta CLAVE_PANEL, el panel no aceptará órdenes (el menú de consola sí).\n");
    }
    while (1) {
        tam_cli = sizeof(dir_cli);
        int cli = accept(s_http, (struct sockaddr *)&dir_cli, &tam_cli);
        if (cli == -1) {
            continue;
        }
        int *cliente = malloc(sizeof(int));
        if (cliente == NULL) {
            close(cli);
            continue;
        }
        *cliente = cli;
        pthread_t hilo_cliente;
        if (pthread_create(&hilo_cliente, NULL, atender_cliente_http, cliente) != 0) {
            close(cli);
            free(cliente);
            continue;
        }
        pthread_detach(hilo_cliente);
    }
    return NULL;
}

// clave para cifrar con una estación: la que le di al autenticarse (está en la BD)
// 0 si hay clave, -1 si no (sin autenticar o revocada)
int clave_de_estacion(const char *id_ws, unsigned char clave[CLAVE_BYTES]) {
    sqlite3 *db = NULL;
    int resultado = -1;
    if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
        sqlite3_busy_timeout(db, 2000);
        resultado = leer_clave_bd(db, id_ws, clave);
    }
    sqlite3_close(db);
    return resultado;
}

// autenticación de una estación: AUTH#<id>#<datos> con los datos cifrados con la clave sacada del token del Registry
// si el token es suyo y no ha caducado, le genero una clave aes nueva y se la mando cifrada con el token
void autenticar_estacion(const char *id_ws, const char *datos, const char *ip, char *respuesta, size_t tam) {
    sqlite3 *db = NULL;
    sqlite3_stmt *stmt = NULL;
    char token[128] = "";
    sqlite3_int64 caduca = 0;
    int revocada = 0;
    int registrada = 0;
    const char *motivo = NULL;
    unsigned char clave_token[CLAVE_BYTES];
    char claro[256];
    char esperado[160];

    if (sqlite3_open("db_data/water_management.db", &db) != SQLITE_OK || sqlite3_busy_timeout(db, 3000) != SQLITE_OK ||
        sqlite3_exec(db, "BEGIN IMMEDIATE;", NULL, NULL, NULL) != SQLITE_OK) {
        sqlite3_close(db);
        snprintf(respuesta, tam, "STATUS#ERROR#Sin conexion a la BD\n");
        return;
    }
    const char *consulta = "SELECT c.token, c.token_caduca, e.bloqueo_clave FROM credenciales c JOIN estaciones e ON e.id = c.id_ws WHERE c.id_ws = ? AND c.registrada = 1;";
    if (sqlite3_prepare_v2(db, consulta, -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, id_ws, -1, SQLITE_TRANSIENT);
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            registrada = 1;
            if (sqlite3_column_text(stmt, 0) != NULL) {
                snprintf(token, sizeof(token), "%s", (const char *)sqlite3_column_text(stmt, 0));
            }
            caduca = sqlite3_column_int64(stmt, 1);
            revocada = sqlite3_column_int(stmt, 2);
        }
    }
    sqlite3_finalize(stmt);

    if (!registrada) {
        motivo = "la estacion no esta registrada en WM_Registry";
    } else if (token[0] == '\0') {
        motivo = "no tiene token del Registry (o ya lo uso)";
    } else if (caduca < (sqlite3_int64)time(NULL)) {
        motivo = "el token ha caducado";
    } else {
        // si descifra con la clave del token es que la estación tiene ese token (el token no viaja)
        clave_de_token(token, clave_token);
        snprintf(esperado, sizeof(esperado), "AUTH#%s", id_ws);
        if (descifrar(clave_token, id_ws, datos, claro, sizeof(claro)) < 0 || strcmp(claro, esperado) != 0) {
            motivo = "el token no es valido";
        }
    }
    if (motivo != NULL) {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        sqlite3_close(db);
        OPENSSL_cleanse(clave_token, sizeof(clave_token));
        printf(">>> Autenticacion de %s denegada: %s <<<\n", id_ws, motivo);
        char detalle[256];
        snprintf(detalle, sizeof(detalle), "Autenticacion denegada: %s", motivo);
        auditar("WS", id_ws, ip, "AUTENTICACION_FALLIDA", "CENTRAL", "ERROR", detalle);
        snprintf(respuesta, tam, "STATUS#ERROR#Autenticacion denegada: %s\n", motivo);
        return;
    }

    // clave nueva y aleatoria, distinta para cada estación; el token ya no vale más (un solo uso)
    unsigned char clave[CLAVE_BYTES];
    char clave_b64[64];
    int ok = generar_aleatorio(clave, CLAVE_BYTES) == 0 && base64_codificar(clave, CLAVE_BYTES, clave_b64, sizeof(clave_b64)) > 0;
    if (ok && sqlite3_prepare_v2(db, "UPDATE credenciales SET clave_aes = ?, token = NULL, token_caduca = NULL WHERE id_ws = ?;", -1, &stmt, NULL) == SQLITE_OK) {
        sqlite3_bind_text(stmt, 1, clave_b64, -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt, 2, id_ws, -1, SQLITE_TRANSIENT);
        ok = sqlite3_step(stmt) == SQLITE_DONE;
    } else {
        ok = 0;
    }
    sqlite3_finalize(stmt);
    // queda esperando el latido; si tenía las claves revocadas, al volver estará disponible
    ok = ok && ejecutar_con_id(db, "UPDATE estaciones SET estado_pre_desconexion = CASE WHEN bloqueo_clave = 1 THEN 'DISPONIBLE' WHEN estado = 'DESCONECTADA' THEN estado_pre_desconexion ELSE estado END, estado = 'DESCONECTADA', caudal = 0.0, ultimo_latido = 0, bloqueo_clave = 0, incidencia = NULL WHERE id = ?;", id_ws) == 0;
    if (ok && revocada) {
        char orden[160];
        snprintf(orden, sizeof(orden), "%s#ACTIVAR_ESTACION", id_ws); // va cifrada ya con la clave nueva
        ok = guardar_mensaje_pendiente(db, "wm_ordenes_ws", orden) == 0;
    }
    char texto[128];
    char cifrado[512];
    snprintf(texto, sizeof(texto), "STATUS#OK#%s", clave_b64);
    ok = ok && cifrar(clave_token, id_ws, texto, cifrado, sizeof(cifrado)) > 0; // la clave viaja cifrada con el token
    if (ok && sqlite3_exec(db, "COMMIT;", NULL, NULL, NULL) == SQLITE_OK) {
        snprintf(respuesta, tam, "ENC#%s#%s\n", id_ws, cifrado);
        char info[256];
        snprintf(info, sizeof(info), "Estacion %s autenticada; esperando latido del Monitor", id_ws);
        guardar_ultima_peticion(info);
        printf(">>> %s autenticada con su token: clave nueva entregada; esperando latido <<<\n", id_ws);
        auditar("WS", id_ws, ip, "AUTENTICACION_OK", "CENTRAL", "OK", "Token del Registry valido: clave de cifrado nueva entregada");
    } else {
        sqlite3_exec(db, "ROLLBACK;", NULL, NULL, NULL);
        snprintf(respuesta, tam, "STATUS#ERROR#No se pudo completar la autenticacion\n");
    }
    sqlite3_close(db);
    OPENSSL_cleanse(clave, sizeof(clave));
    OPENSSL_cleanse(clave_b64, sizeof(clave_b64));
    OPENSSL_cleanse(texto, sizeof(texto));
    OPENSSL_cleanse(clave_token, sizeof(clave_token));
}

// descifra ENC#<id_ws>#<base64> y comprueba que el mensaje es de esa misma estación (#26)
// devuelve 0 si vale, -2 si la estación no tiene clave y -1 si no se entiende (lo apunto en la auditoría)
int descifrar_trama_estacion(char *mensaje, size_t tam, char *id_ws, size_t tam_id, const char *ip) {
    unsigned char clave[CLAVE_BYTES];
    char claro[1024];
    char copia[1024];
    char *id = mensaje + 4; // después de "ENC#"
    char *datos = strchr(id, '#');
    id_ws[0] = '\0';
    if (datos == NULL || datos == id || (size_t)(datos - id) >= tam_id) {
        auditar("WS", "", ip, "MENSAJE_RECHAZADO", "CENTRAL", "ERROR", "Mensaje cifrado con un formato que no es ENC#id#datos");
        return -1;
    }
    *datos = '\0';
    datos++;
    if (clave_de_estacion(id, clave) != 0) {
        printf(">>> Mensaje de %s rechazado: no tiene clave (sin autenticar o revocada) <<<\n", id);
        auditar("WS", id, ip, "MENSAJE_RECHAZADO", "CENTRAL", "ERROR", "La estacion no tiene clave (sin autenticar o revocada)");
        return -2;
    }
    int n = descifrar(clave, id, datos, claro, sizeof(claro));
    OPENSSL_cleanse(clave, sizeof(clave));
    if (n < 0) {
        // claves distintas en los dos extremos o mensaje modificado: aviso solo la primera vez
        char texto[256];
        snprintf(texto, sizeof(texto), "Imposible conectar con WS %s. Mensajes no comprensibles.", id);
        if (marcar_incidencia(id, texto)) {
            printf(">>> %s (clave incorrecta o mensaje modificado) <<<\n", texto);
            auditar("WS", id, ip, "MENSAJE_RECHAZADO", "CENTRAL", "ERROR", "Mensajes no comprensibles: clave incorrecta o mensaje modificado (posible ataque)");
        }
        return -1;
    }
    claro[strcspn(claro, "\r\n")] = '\0';
    snprintf(copia, sizeof(copia), "%s", claro);
    // el id de dentro va en el primer campo (WS-01#INICIO_RIEGO...) o en el segundo (LATIDO#WS-01...)
    char *primero = strtok(copia, "#");
    char *segundo = strtok(NULL, "#");
    if ((primero == NULL || strcmp(primero, id) != 0) && (segundo == NULL || strcmp(segundo, id) != 0)) {
        printf(">>> Mensaje de %s rechazado: habla en nombre de otra estacion <<<\n", id);
        auditar("WS", id, ip, "MENSAJE_RECHAZADO", "CENTRAL", "ERROR", "Posible suplantacion: el mensaje cifrado es de otra estacion");
        return -1;
    }
    if (marcar_incidencia(id, NULL)) {
        printf(">>> Comunicacion con WS %s restablecida: las claves vuelven a ser correctas <<<\n", id);
        auditar("WS", id, ip, "COMUNICACION_RESTABLECIDA", "CENTRAL", "OK", "Las claves vuelven a coincidir");
    }
    snprintf(id_ws, tam_id, "%s", id);
    snprintf(mensaje, tam, "%s", claro);
    OPENSSL_cleanse(claro, sizeof(claro));
    return 0;
}

// cifra la respuesta a la estación con su clave (#26)
void cifrar_respuesta_estacion(const char *id_ws, char *respuesta, size_t tam) {
    unsigned char clave[CLAVE_BYTES];
    char texto[512];
    char datos[1024];
    snprintf(texto, sizeof(texto), "%s", respuesta);
    texto[strcspn(texto, "\r\n")] = '\0';
    if (clave_de_estacion(id_ws, clave) == 0 && cifrar(clave, id_ws, texto, datos, sizeof(datos)) > 0) {
        snprintf(respuesta, tam, "ENC#%s#%s\n", id_ws, datos);
    } else {
        snprintf(respuesta, tam, "STATUS#ERROR#No se pudo cifrar la respuesta\n");
    }
    OPENSSL_cleanse(clave, sizeof(clave));
}

// inicializa la base de datos, Kafka y los hilos de Central
int main(int argc, char *argv[]) {
    setbuf(stdout, NULL);

    struct sockaddr_in dir_servidor, dir_cliente;
    unsigned int long_dir_cliente;
    int s2, proceso;
    int opt = 1;
    char mensaje[1024], respuesta[1024];
    int recibidos;
    char *tipo_mensaje, *id_estacion, *ubicacion;

    if (argc < 3) {
        fprintf(stderr, "Uso: %s <PUERTO> <IP_KAFKA> [PUERTO_HTTP]\n", argv[0]);
        return 1;
    }

    char *servidor_puerto = argv[1];
    char *ip_kafka = argv[2];
    int puerto_http = 8081;
    if (argc >= 4) {
        puerto_http = atoi(argv[3]);
    }
    else if (getenv("PORT") && atoi(getenv("PORT")) != atoi(servidor_puerto)) {
        puerto_http = atoi(getenv("PORT"));
    }

    mkdir("db_data", 0777);

    printf("Iniciando WM_Central...\n");
    printf("- Puerto Sockets TCP: %s\n", servidor_puerto);
    printf("- Puerto Web HTTP:    %d\n", puerto_http);
    printf("- Broker Kafka:       %s\n", ip_kafka);

    s = socket(AF_INET, SOCK_STREAM, 0);
    if (s == -1) {
        perror("Error al crear socket");
        return 1;
    }

    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    dir_servidor.sin_family = AF_INET;
    dir_servidor.sin_port = htons(atoi(servidor_puerto));
    dir_servidor.sin_addr.s_addr = INADDR_ANY;

    if (bind(s, (struct sockaddr *)&dir_servidor, sizeof(dir_servidor)) == -1) {
        perror("Error al asociar socket con puerto");
        close(s);
        return 1;
    }

    if (listen(s, 5) == -1) {
        perror("Error al escuchar conexiones");
        close(s);
        return 1;
    }

    signal(SIGINT, finalizar);
    signal(SIGCHLD, SIG_IGN);
    signal(SIGPIPE, SIG_IGN); // si el navegador corta antes, write da error en vez de tumbar Central

    sqlite3 *db_init = NULL;
    if (sqlite3_open("db_data/water_management.db", &db_init) != SQLITE_OK) {
        fprintf(stderr, "No se pudo abrir la base de datos SQLite.\n");
        if (db_init) {
            sqlite3_close(db_init);
        }
        return 1;
    }
    sqlite3_busy_timeout(db_init, 2000);
    const char *sql_create = "PRAGMA journal_mode=WAL;" // WAL permite leer mientras otro escribe; synchronous FULL asegura que un commit no se pierde
                             "PRAGMA synchronous=FULL;"
                             "CREATE TABLE IF NOT EXISTS estaciones ("
                             "id TEXT PRIMARY KEY, "
                             "ubicacion TEXT, "
                             "estado TEXT DEFAULT 'DISPONIBLE', "
                             "caudal REAL DEFAULT 0.0, "
                             "volumen REAL DEFAULT 0.0, "
                             "operario TEXT DEFAULT NULL, "
                             "estado_pre_desconexion TEXT DEFAULT 'DISPONIBLE', "
                             "ultimo_latido INTEGER DEFAULT 0, "
                             "riego_inicio INTEGER DEFAULT NULL, "
                             "riego_fin INTEGER DEFAULT NULL, "
                             "bloqueo_clima INTEGER DEFAULT 0);" // 1 = parada por alerta de clima
                             "CREATE TABLE IF NOT EXISTS operarios ("
                             "id TEXT PRIMARY KEY, "
                             "nombre TEXT, "
                             "ultima_peticion INTEGER DEFAULT NULL, "
                             "ultima_estacion TEXT DEFAULT NULL, "
                             "ultimo_resultado TEXT DEFAULT NULL);"
                             "CREATE TABLE IF NOT EXISTS kafka_outbox ("
                             "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                             "topic TEXT NOT NULL, "
                             "payload TEXT NOT NULL, "
                             "creado INTEGER NOT NULL, "
                             "entregado INTEGER NOT NULL DEFAULT 0);"
                             // alertas que WM_W crea y borra por la API
                             "CREATE TABLE IF NOT EXISTS alertas ("
                             "id_ws TEXT PRIMARY KEY, "
                             "motivo TEXT NOT NULL, "
                             "ciudad TEXT NOT NULL, "
                             "temperatura REAL, "
                             "fecha_hora TEXT NOT NULL);"
                             // credenciales que da el Registry, el token caducable y la clave aes de cada estación
                             "CREATE TABLE IF NOT EXISTS credenciales ("
                             "id_ws TEXT PRIMARY KEY, "
                             "ubicacion TEXT NOT NULL, "
                             "token_registro TEXT NOT NULL, "
                             "clave_aes TEXT DEFAULT NULL, "
                             "registrada INTEGER DEFAULT 1, "
                             "fecha_registro INTEGER NOT NULL, "
                             "token TEXT DEFAULT NULL, "
                             "token_caduca INTEGER DEFAULT NULL);"
                             // último clima de cada estación que manda WM_W (o el error si no pudo)
                             "CREATE TABLE IF NOT EXISTS clima ("
                             "id_ws TEXT PRIMARY KEY, "
                             "ciudad TEXT, "
                             "temperatura REAL, "
                             "descripcion TEXT, "
                             "error TEXT, "
                             "fecha_hora TEXT NOT NULL);"
                             // auditoría (#30): con los triggers no se puede modificar ni borrar
                             "CREATE TABLE IF NOT EXISTS auditoria ("
                             "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                             "fecha_hora TEXT NOT NULL, "
                             "origen TEXT NOT NULL, "
                             "id_origen TEXT, "
                             "ip TEXT, "
                             "accion TEXT NOT NULL, "
                             "recurso TEXT, "
                             "resultado TEXT NOT NULL, "
                             "detalle TEXT);"
                             "CREATE TRIGGER IF NOT EXISTS auditoria_sin_cambios BEFORE UPDATE ON auditoria "
                             "BEGIN SELECT RAISE(ABORT, 'la auditoria no se puede modificar'); END;"
                             "CREATE TRIGGER IF NOT EXISTS auditoria_sin_borrados BEFORE DELETE ON auditoria "
                             "BEGIN SELECT RAISE(ABORT, 'la auditoria no se puede borrar'); END;";
    char *err_init = NULL;
    int init_ok = sqlite3_exec(db_init, sql_create, NULL, NULL, &err_init) == SQLITE_OK;
    if (!init_ok) {
        const char *detalle_error = err_init;
        if (detalle_error == NULL) {
            detalle_error = "desconocido";
        }
        fprintf(stderr, "Error al crear el esquema SQLite: %s\n", detalle_error);
        sqlite3_free(err_init);
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "caudal", "REAL DEFAULT 0.0") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "volumen", "REAL DEFAULT 0.0") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "operario", "TEXT DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "estado_pre_desconexion", "TEXT DEFAULT 'DISPONIBLE'") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "ultimo_latido", "INTEGER DEFAULT 0") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "riego_inicio", "INTEGER DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "riego_fin", "INTEGER DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "bloqueo_clima", "INTEGER DEFAULT 0") != 0) {
        init_ok = 0;
    }
    // 1 = claves revocadas; incidencia = error de comunicación que ve el Front
    if (init_ok && asegurar_columna(db_init, "estaciones", "bloqueo_clave", "INTEGER DEFAULT 0") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "estaciones", "incidencia", "TEXT DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "credenciales", "token", "TEXT DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "credenciales", "token_caduca", "INTEGER DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    // última actividad de cada operario (para la API); se añaden si la BD es vieja
    if (init_ok && asegurar_columna(db_init, "operarios", "ultima_peticion", "INTEGER DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "operarios", "ultima_estacion", "TEXT DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    if (init_ok && asegurar_columna(db_init, "operarios", "ultimo_resultado", "TEXT DEFAULT NULL") != 0) {
        init_ok = 0;
    }
    if (init_ok && cargar_estaciones_config(db_init) != 0) {
        fprintf(stderr, "No se pudo cargar config/estaciones.txt.\n");
        init_ok = 0;
    }
    if (init_ok && cargar_operarios_config(db_init) != 0) {
        fprintf(stderr, "No se pudo cargar config/operarios.txt.\n");
        init_ok = 0;
    }
    if (init_ok) { // al arrancar todas quedan DESCONECTADA hasta que llegue un latido 
        const char *sql_seed = "UPDATE estaciones SET estado_pre_desconexion = CASE WHEN estado = 'DESCONECTADA' THEN COALESCE(estado_pre_desconexion, 'DISPONIBLE') ELSE estado END, estado = 'DESCONECTADA', caudal = 0.0, ultimo_latido = 0 WHERE bloqueo_clave = 0;"; // las revocadas siguen fuera de servicio
        if (sqlite3_exec(db_init, sql_seed, NULL, NULL, &err_init) != SQLITE_OK) {
            const char *detalle_error = err_init;
            if (detalle_error == NULL) {
                detalle_error = "desconocido";
            }
            fprintf(stderr, "Error al preparar las estaciones en SQLite: %s\n", detalle_error);
            sqlite3_free(err_init);
            init_ok = 0;
        }
    }
    sqlite3_close(db_init);
    if (!init_ok) {
        return 1;
    }
    guardar_ultima_peticion("Central iniciada correctamente");
    printf("[CENTRAL] Base de datos SQLite inicializada con campos de telemetría, operario y latido.\n");

    pthread_t hilo_kafka;
    pthread_create(&hilo_kafka, NULL, hilo_consumidor_kafka, (void *)ip_kafka);

    pthread_t hilo_pendientes;
    pthread_create(&hilo_pendientes, NULL, hilo_publicador_pendientes, (void *)ip_kafka);

    pthread_t hilo_menu;
    pthread_create(&hilo_menu, NULL, hilo_menu_central, (void *)ip_kafka);

    pthread_t hilo_http;
    pthread_create(&hilo_http, NULL, hilo_http_panel, (void *)&puerto_http);

    pthread_t hilo_vigilancia;
    pthread_create(&hilo_vigilancia, NULL, hilo_vigilancia_monitores, NULL);

    pthread_t hilo_clima;
    pthread_create(&hilo_clima, NULL, hilo_alertas_clima, NULL);

    while (1) {
        long_dir_cliente = sizeof(dir_cliente);
        s2 = accept(s, (struct sockaddr *)&dir_cliente, &long_dir_cliente);
        if (s2 == -1) { continue; }

        proceso = fork(); // un proceso hijo por conexión: Central atiende a varios Monitores a la vez (servidor concurrente)
        if (proceso == -1) { perror("Error al crear proceso"); close(s2); continue; }

        if (proceso == 0) {
            close(s);
            if (s_http != -1) {
                close(s_http);
            }

            char *ip_cliente = inet_ntoa(dir_cliente.sin_addr); // ip de la estación para la auditoría

            recibidos = read(s2, mensaje, sizeof(mensaje) - 1);
            if (recibidos > 0) {
                mensaje[recibidos] = '\0';
                mensaje[strcspn(mensaje, "\r\n")] = '\0';
                printf("Mensaje TCP recibido [%d]: %s\n", recibidos, mensaje);

                // LATIDO, AVERIA y REPARADO tienen que venir cifrados con la clave de la estación
                // AUTH va cifrado con la clave sacada del token del Registry
                char id_cifrado[64] = "";
                int rechazado = 0; // 1 = ya tengo la respuesta y no hay que procesar nada más
                if (strncmp(mensaje, "ENC#", 4) == 0) {
                    int descifrado = descifrar_trama_estacion(mensaje, sizeof(mensaje), id_cifrado, sizeof(id_cifrado), ip_cliente);
                    if (descifrado == -2) {
                        rechazado = 1; // no toco el estado de la estación
                        snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#CLAVE_REVOCADA\n");
                    } else if (descifrado != 0) {
                        rechazado = 1;
                        snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#NO_COMPRENSIBLE\n");
                    }
                } else if (strncmp(mensaje, "AUTH#", 5) == 0) {
                    char *id_auth = mensaje + 5;
                    char *datos_auth = strchr(id_auth, '#');
                    if (datos_auth != NULL && datos_auth != id_auth && datos_auth - id_auth < 64) {
                        *datos_auth = '\0';
                        autenticar_estacion(id_auth, datos_auth + 1, ip_cliente, respuesta, sizeof(respuesta));
                    } else {
                        snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Formato de trama incorrecto\n");
                    }
                    rechazado = 1; // la respuesta ya está hecha
                } else {
                    char copia[1024];
                    snprintf(copia, sizeof(copia), "%s", mensaje);
                    strtok(copia, "#");
                    const char *quien = strtok(NULL, "#");
                    if (quien == NULL) {
                        quien = "";
                    }
                    rechazado = 1;
                    printf(">>> Mensaje sin cifrar rechazado (%s) <<<\n", ip_cliente);
                    auditar("WS", quien, ip_cliente, "MENSAJE_RECHAZADO", "CENTRAL", "ERROR", "Mensaje sin cifrar rechazado");
                    snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Los mensajes tienen que ir cifrados\n");
                }

                tipo_mensaje = strtok(mensaje, "#");
                id_estacion = strtok(NULL, "#");
                ubicacion = strtok(NULL, "#");

                if (!rechazado && tipo_mensaje != NULL && id_estacion != NULL) {
                    if (strcmp(tipo_mensaje, "LATIDO") == 0) { // cada latido actualiza ultimo_latido y saca a la estación de DESCONECTADA
                        sqlite3 *db = NULL;
                        if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                            sqlite3_busy_timeout(db, 2000);
                            const char *estado_latido = "OK";
                            if (ubicacion != NULL && strcmp(ubicacion, "FUGA") == 0) {
                                estado_latido = "FUGA";
                            }
                            if (strcmp(estado_latido, "FUGA") == 0) {
                                int fuga = registrar_averia_central(db, id_estacion, "FUGA");
                                if (fuga >= 0) {
                                    snprintf(respuesta, sizeof(respuesta), "STATUS#OK#Latido recibido\n");
                                } else {
                                    snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#No se pudo guardar la fuga\n");
                                }
                                if (fuga == 1) {
                                    auditar("WS", id_estacion, ip_cliente, "FUGA", id_estacion, "ERROR", "El latido del Monitor avisa de FUGA");
                                }
                            } else {
                                // miro si estaba desconectada para avisar de que vuelve
                                int volvia = 0;
                                sqlite3_stmt *stmt_antes = NULL;
                                if (sqlite3_prepare_v2(db, "SELECT 1 FROM estaciones WHERE id = ? AND estado = 'DESCONECTADA';", -1, &stmt_antes, NULL) == SQLITE_OK) {
                                    sqlite3_bind_text(stmt_antes, 1, id_estacion, -1, SQLITE_TRANSIENT);
                                    volvia = sqlite3_step(stmt_antes) == SQLITE_ROW;
                                }
                                sqlite3_finalize(stmt_antes);
                                if (volvia) {
                                    printf(">>> WS %s conectada: vuelven a llegar sus latidos <<<\n", id_estacion);
                                    auditar("WS", id_estacion, ip_cliente, "CAMBIO_ESTADO", id_estacion, "OK", "Vuelven a llegar latidos: sale de DESCONECTADA");
                                }
                                sqlite3_stmt *stmt = NULL;
                                const char *sql_latido = "UPDATE estaciones SET ultimo_latido = CAST(strftime('%s','now') AS INTEGER), estado = CASE WHEN estado = 'FUERA_SERVICIO' THEN 'FUERA_SERVICIO' WHEN estado = 'DESCONECTADA' AND estado_pre_desconexion = 'FUERA_SERVICIO' THEN 'FUERA_SERVICIO' WHEN operario IS NOT NULL THEN 'REGANDO' WHEN estado = 'DESCONECTADA' THEN 'DISPONIBLE' WHEN estado = 'FUGA' THEN 'DISPONIBLE' ELSE estado END, estado_pre_desconexion = CASE WHEN estado = 'DESCONECTADA' AND estado_pre_desconexion = 'FUERA_SERVICIO' THEN 'FUERA_SERVICIO' WHEN estado = 'DESCONECTADA' THEN 'DISPONIBLE' ELSE estado_pre_desconexion END WHERE id = ?;";
                                if (sqlite3_prepare_v2(db, sql_latido, -1, &stmt, NULL) == SQLITE_OK) {
                                    sqlite3_bind_text(stmt, 1, id_estacion, -1, SQLITE_TRANSIENT);
                                    if (sqlite3_step(stmt) == SQLITE_DONE && sqlite3_changes(db) > 0) {
                                        snprintf(respuesta, sizeof(respuesta), "STATUS#OK#Latido recibido\n");
                                    } else {
                                        snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Estacion no autorizada\n");
                                    }
                                } else {
                                    snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Fallo al procesar latido\n");
                                }
                                sqlite3_finalize(stmt);
                            }
                            sqlite3_close(db);
                        } else {
                            snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Sin conexion a la BD\n");
                        }
                    }
                    else if (strcmp(tipo_mensaje, "AVERIA") == 0) { // el Monitor avisa de fuga o de Engine caído; la estación pasa a FUGA y se avisa al FO si estaba regando
                        sqlite3 *db = NULL;
                        if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                            sqlite3_busy_timeout(db, 2000);
                            const char *causa = ubicacion;
                            if (causa == NULL || causa[0] == '\0') {
                                causa = "FUGA";
                            }
                            int fuga = registrar_averia_central(db, id_estacion, causa);
                            if (fuga >= 0) {
                                char info[256];
                                snprintf(info, sizeof(info), "Alerta TCP: Estación %s reporta %s", id_estacion, causa);
                                guardar_ultima_peticion(info);
                                printf(">>> BD: Estacion %s reporta %s <<<\n", id_estacion, causa);
                                snprintf(respuesta, sizeof(respuesta), "STATUS#OK#Incidencia registrada\n");
                                if (fuga == 1) {
                                    char detalle[128];
                                    snprintf(detalle, sizeof(detalle), "Averia avisada por el Monitor: %s", causa);
                                    auditar("WS", id_estacion, ip_cliente, "FUGA", id_estacion, "ERROR", detalle);
                                }
                            } else {
                                snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#No se pudo registrar la incidencia\n");
                            }
                            sqlite3_close(db);
                        } else {
                            snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Sin conexion a la BD\n");
                        }
                    }
                    else if (strcmp(tipo_mensaje, "REPARADO") == 0) {
                        sqlite3 *db = NULL;
                        if (sqlite3_open("db_data/water_management.db", &db) == SQLITE_OK) {
                            sqlite3_busy_timeout(db, 2000);
                            if (registrar_reparacion_central(db, id_estacion) == 0) {
                                char info[256];
                                snprintf(info, sizeof(info), "Aviso TCP: Estación %s REPARADA (DISPONIBLE)", id_estacion);
                                guardar_ultima_peticion(info);
                                printf(">>> BD: Estacion %s reporta que ha sido REPARADA (estado -> DISPONIBLE) <<<\n", id_estacion);
                                snprintf(respuesta, sizeof(respuesta), "STATUS#OK#Estacion actualizada a DISPONIBLE\n");
                                auditar("WS", id_estacion, ip_cliente, "REPARACION", id_estacion, "OK", "El Monitor avisa de que la estacion esta reparada");
                            } else {
                                snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#No se pudo registrar la reparacion\n");
                            }
                            sqlite3_close(db);
                        } else {
                            snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Sin conexion a la BD\n");
                        }
                    }
                    else {
                        snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Comando no reconocido\n");
                    }
                } else if (!rechazado) {
                    snprintf(respuesta, sizeof(respuesta), "STATUS#ERROR#Formato de trama incorrecto\n");
                }
                if (!rechazado && id_cifrado[0] != '\0') {
                    cifrar_respuesta_estacion(id_cifrado, respuesta, sizeof(respuesta)); // respondo con la misma clave
                }

                size_t enviados_respuesta = 0; // bucle por si write no envía la respuesta completa de una vez
                size_t longitud_respuesta = strlen(respuesta);
                while (enviados_respuesta < longitud_respuesta) {
                    ssize_t enviados = write(s2, respuesta + enviados_respuesta,
                                             longitud_respuesta - enviados_respuesta);
                    if (enviados <= 0) {
                        break;
                    }
                    enviados_respuesta += (size_t)enviados;
                }
            }

            close(s2);
            exit(0);
        } else {
            close(s2);
        }
    }
    close(s);
    return 0;
}
