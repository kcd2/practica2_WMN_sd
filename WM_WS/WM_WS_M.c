#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/time.h>
#include <time.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <string.h>
#include <signal.h>
#include <pthread.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <curl/curl.h>
#include <openssl/crypto.h>
#include "../comun/cifrado.h"

char *servidor_ip;
char *servidor_puerto;
char *puerto_local_engine;
char *id_estacion;
char *ubicacion;

char url_registry[256];         // https://<central>:8443 o lo que ponga REGISTRY_URL
const char *ca_registry = NULL; // cert del Registry (REGISTRY_CA), si no se usan las CA del sistema
char ruta_credencial[256];      // ws_data/<id>_credencial.txt

int s_local_servidor = -1;
int s_engine_cliente = -1;
int engine_conectado = 0;
int en_fuga = 0;        // 0 = DISPONIBLE, 1 = FUGA
int comando_engine = 0; // 0 = PING normal, 1 = DETENER_FUGA, 2 = RESTABLECER
int central_conectada = 0;
unsigned char clave_estacion[CLAVE_BYTES]; // clave que me da Central al autenticarme (solo en memoria)
int tiene_clave = 0;                       // 0 = sin autenticar o clave revocada
unsigned char clave_original[CLAVE_BYTES]; // copia para la opción 6 (simular un cambio de clave)
int clave_cambiada = 0;
int claves_mal = 0;                        // 1 = Central no entiende mis mensajes (o yo los suyos)
const unsigned char *clave_auth = NULL;    // clave sacada del token, solo mientras me autentico
char error_central[200] = "";              // último problema con Central, para avisar solo cuando cambia
pthread_mutex_t mutex_estado_monitor = PTHREAD_MUTEX_INITIALIZER;

// enseña el problema con Central solo cuando cambia, y avisa cuando se arregla
void avisar_estado_central(const char *error)
{
    pthread_mutex_lock(&mutex_estado_monitor);
    if (strcmp(error, error_central) != 0) {
        if (error[0] != '\0') {
            fprintf(stderr, "[MONITOR] %s\n", error);
        } else {
            printf("[MONITOR] Comunicacion con WM_Central restablecida.\n");
        }
        snprintf(error_central, sizeof(error_central), "%s", error);
    }
    pthread_mutex_unlock(&mutex_estado_monitor);
}

// cierra los sockets del Monitor cuando termina el proceso
void finalizar(int sig)
{
    printf("\n[MONITOR] Cerrando sockets y finalizando ejecucion...\n");
    if (s_engine_cliente != -1) {
        close(s_engine_cliente);
    }
    if (s_local_servidor != -1) {
        close(s_local_servidor);
    }
    exit(0);
}

// envia un mensaje a Central y recoge su respuesta
int enviar_trama_central(const char *mensaje, char *respuesta, int tam_respuesta)
{
    struct sockaddr_in direccion;
    struct hostent *he;
    int s;
    int n, enviados, recibidos;
    int es_latido = strncmp(mensaje, "LATIDO#", 7) == 0;
    // todo lo que mando a Central va cifrado con mi clave (ENC#<id>#<base64>); el AUTH ya va cifrado con el token
    int es_auth = strncmp(mensaje, "AUTH#", 5) == 0;
    int cifrada = !es_auth;
    unsigned char clave[CLAVE_BYTES];
    int con_clave;
    pthread_mutex_lock(&mutex_estado_monitor);
    memcpy(clave, clave_estacion, CLAVE_BYTES);
    con_clave = tiene_clave;
    pthread_mutex_unlock(&mutex_estado_monitor);
    if (es_auth) {
        memcpy(clave, clave_auth, CLAVE_BYTES); // la respuesta del AUTH viene cifrada con la clave del token
    } else if (!con_clave) {
        return -1; // sin autenticar no hablo con Central
    }
    char trama[2048];
    const char *a_enviar = mensaje;
    if (cifrada) {
        char texto[1024];
        char datos[1600];
        snprintf(texto, sizeof(texto), "%s", mensaje);
        texto[strcspn(texto, "\r\n")] = '\0';
        if (cifrar(clave, id_estacion, texto, datos, sizeof(datos)) < 0) {
            if (!es_latido) {
                fprintf(stderr, "[MONITOR] No se pudo cifrar la trama para WM_Central\n");
            }
            return -1;
        }
        snprintf(trama, sizeof(trama), "ENC#%s#%s\n", id_estacion, datos);
        a_enviar = trama;
    }

    // abrimos el socket
    s = socket(AF_INET, SOCK_STREAM, 0);
    if (s == -1)
    {
        if (!es_latido) {
            fprintf(stderr, "Error. No se puede abrir el socket\n");
        }
        return -1;
    }

    // resolver IP o Nombre de Contenedor (Docker DNS)
    he = gethostbyname(servidor_ip);
    if (he == NULL)
    {
        if (!es_latido) {
            fprintf(stderr, "Error. No se puede resolver el host/IP de Central: %s\n", servidor_ip);
        }
        close(s);
        return -1;
    }

    // conectar al servidor
    direccion.sin_family = AF_INET;
    direccion.sin_port = htons(atoi(servidor_puerto));
    memcpy(&direccion.sin_addr, he->h_addr_list[0], he->h_length);

    // timeout de 2 s para que si Central cae el Monitor no se quede bloqueado en connect/read
    struct timeval timeout;
    timeout.tv_sec = 2;
    timeout.tv_usec = 0;
    if (setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == -1 ||
        setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == -1) {
        if (!es_latido) {
            fprintf(stderr, "Error configurando el tiempo de espera del socket\n");
        }
        close(s);
        pthread_mutex_lock(&mutex_estado_monitor);
        central_conectada = 0;
        pthread_mutex_unlock(&mutex_estado_monitor);
        return -1;
    }
    if (connect(s, (struct sockaddr *)&direccion, sizeof(direccion)) == -1) {
        if (!es_latido) {
            fprintf(stderr, "Error. No se puede conectar al servidor (%s:%s)\n", servidor_ip, servidor_puerto);
        }
        avisar_estado_central("Imposible conectar con WM_Central.");
        close(s);
        pthread_mutex_lock(&mutex_estado_monitor);
        central_conectada = 0;
        pthread_mutex_unlock(&mutex_estado_monitor);
        return -1;
    }

    // enviar mensaje
    n = strlen(a_enviar);
    enviados = write(s, a_enviar, n);
    if (enviados == -1 || enviados < n)
    {
        if (!es_latido) {
            fprintf(stderr, "Error enviando la trama a WM_Central\n");
        }
        pthread_mutex_lock(&mutex_estado_monitor);
        central_conectada = 0;
        pthread_mutex_unlock(&mutex_estado_monitor);
        close(s);
        return -1;
    }
    if (!es_latido && cifrada) {
        printf("[MONITOR] Trama enviada a Central (cifrada): %s", mensaje);
    } else if (!es_latido) {
        printf("[MONITOR] Trama enviada a Central: %s", mensaje);
    }

    // recibir respuesta
    n = tam_respuesta - 1;
    recibidos = read(s, respuesta, n);

    if (recibidos <= 0)
    {
        if (!es_latido) {
            fprintf(stderr, "Error recibiendo respuesta de WM_Central\n");
        }
        avisar_estado_central("Imposible conectar con WM_Central (no responde).");
        pthread_mutex_lock(&mutex_estado_monitor);
        central_conectada = 0;
        pthread_mutex_unlock(&mutex_estado_monitor);
        close(s);
        return -1;
    }
    respuesta[recibidos] = '\0';
    respuesta[strcspn(respuesta, "\r\n")] = '\0';
    // Central contesta en claro cuando no me entiende o no me acepta
    if (strncmp(respuesta, "STATUS#ERROR#", 13) == 0) {
        if (strcmp(respuesta + 13, "CLAVE_REVOCADA") == 0) {
            pthread_mutex_lock(&mutex_estado_monitor);
            tiene_clave = 0;
            pthread_mutex_unlock(&mutex_estado_monitor);
            avisar_estado_central("WM_Central ha revocado la clave de esta estacion. Autenticate de nuevo con la opcion 5 del menu.");
        } else if (strcmp(respuesta + 13, "NO_COMPRENSIBLE") == 0) {
            pthread_mutex_lock(&mutex_estado_monitor);
            claves_mal = 1;
            pthread_mutex_unlock(&mutex_estado_monitor);
            avisar_estado_central("Mensajes con WM_Central no comprensibles (las claves no coinciden).");
        } else if (!es_latido) {
            fprintf(stderr, "[MONITOR] WM_Central responde: %s\n", respuesta + 13);
        }
        pthread_mutex_lock(&mutex_estado_monitor);
        central_conectada = 0;
        pthread_mutex_unlock(&mutex_estado_monitor);
        close(s);
        return -1;
    }
    // la respuesta viene cifrada, si no se puede descifrar no me fío
    char prefijo[160];
    char claro[512];
    snprintf(prefijo, sizeof(prefijo), "ENC#%s#", id_estacion);
    size_t largo_prefijo = strlen(prefijo);
    if (strncmp(respuesta, prefijo, largo_prefijo) != 0 ||
        descifrar(clave, id_estacion, respuesta + largo_prefijo, claro, sizeof(claro)) < 0) {
        avisar_estado_central("Mensajes con WM_Central no comprensibles.");
        pthread_mutex_lock(&mutex_estado_monitor);
        claves_mal = 1;
        central_conectada = 0;
        pthread_mutex_unlock(&mutex_estado_monitor);
        close(s);
        return -1;
    }
    snprintf(respuesta, tam_respuesta, "%s", claro);
    OPENSSL_cleanse(claro, sizeof(claro));
    OPENSSL_cleanse(clave, sizeof(clave));
    if (!es_latido && !es_auth) { // la respuesta del AUTH lleva la clave, no la enseño
        printf("[MONITOR] Respuesta de WM_Central: %s\n", respuesta);
    }

    // validar que la respuesta comience por STATUS#OK
    if (strncmp(respuesta, "STATUS#OK", 9) != 0)
    {
        if (!es_latido) {
            fprintf(stderr, "[MONITOR] Error: La Central rechazo la trama o devolvio un estado no valido.\n");
        }
        pthread_mutex_lock(&mutex_estado_monitor);
        central_conectada = 0;
        pthread_mutex_unlock(&mutex_estado_monitor);
        close(s);
        return -1;
    }

    pthread_mutex_lock(&mutex_estado_monitor);
    // Central contestó OK: la marco conectada, el Engine lo sabe por el CENTRAL_OK/KO de cada ping
    central_conectada = 1;
    claves_mal = 0;
    pthread_mutex_unlock(&mutex_estado_monitor);
    avisar_estado_central("");
    // cerrar el socket
    close(s);
    return 0;
}

// envia periódicamente el estado de la estación a Central
void *hilo_latido_central(void *arg)
{
    char mensaje[128];
    char respuesta[256];
    (void)arg;
    time_t inicio_latidos = time(NULL);
    while (1)
    {
        int fuga_actual;
        int engine_activo;
        int con_clave;
        pthread_mutex_lock(&mutex_estado_monitor);
        fuga_actual = en_fuga;
        engine_activo = engine_conectado;
        con_clave = tiene_clave;
        pthread_mutex_unlock(&mutex_estado_monitor);
        if (!con_clave) { // sin autenticar no mando latidos
            sleep(1);
            continue;
        }

        // si hay fuga o el Engine no está conectado, el propio latido ya avisa de FUGA a Central
        // al arrancar dejo 10 s para que el Engine se reconecte; si no, un riego en curso daría una fuga falsa
        const char *estado = "OK";
        if (fuga_actual || (!engine_activo && time(NULL) - inicio_latidos >= 10)) {
            estado = "FUGA";
        }
        snprintf(mensaje, sizeof(mensaje), "LATIDO#%s#%s\n", id_estacion, estado);
        enviar_trama_central(mensaje, respuesta, sizeof(respuesta));
        sleep(1);
    }
    return NULL;
}


// acepta al Engine, comprueba su estado y avisa a Central
void *hilo_servidor_engine(void *arg)
{
    struct sockaddr_in direccion_local, direccion_cliente;
    socklen_t tam_direccion;
    int opt = 1;
    char buffer[1024];
    char mensaje_central[1024];
    char respuesta_central[1024];
    int enviados, recibidos;

    s_local_servidor = socket(AF_INET, SOCK_STREAM, 0);
    if (s_local_servidor == -1)
    {
        fprintf(stderr, "Error. No se puede abrir el socket local para el Engine\n");
        exit(1);
    }

    setsockopt(s_local_servidor, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    direccion_local.sin_family = AF_INET;
    direccion_local.sin_addr.s_addr = INADDR_ANY;
    direccion_local.sin_port = htons(atoi(puerto_local_engine));

    if (bind(s_local_servidor, (struct sockaddr *)&direccion_local, sizeof(direccion_local)) == -1)
    {
        fprintf(stderr, "Error en bind del puerto local %s para Engine\n", puerto_local_engine);
        close(s_local_servidor);
        exit(1);
    }

    if (listen(s_local_servidor, 5) == -1)
    {
        fprintf(stderr, "Error en listen del socket local\n");
        close(s_local_servidor);
        exit(1);
    }

    printf("[MONITOR] Servidor local abierto en puerto %s esperando a WM_WS_E...\n", puerto_local_engine);

    while (1)
    {
        // el Monitor hace de servidor: el Engine se conecta aquí y cada segundo le mando un ping
        tam_direccion = sizeof(direccion_cliente);
        s_engine_cliente = accept(s_local_servidor, (struct sockaddr *)&direccion_cliente, &tam_direccion);
        if (s_engine_cliente == -1)
        {
            continue;
        }

        printf("[MONITOR] WM_WS_E conectado. Iniciando comprobacion de estado de salud (1s)...\n");
        pthread_mutex_lock(&mutex_estado_monitor);
        engine_conectado = 1;
        pthread_mutex_unlock(&mutex_estado_monitor);

        while (1)
        {
            // ping normal por defecto; si hay un comando pendiente (avería/reparado manual) se lo mando en su lugar
            const char *consulta = "PING";
            int comando_actual;
            int central_actual;
            int claves_actual;
            pthread_mutex_lock(&mutex_estado_monitor);
            comando_actual = comando_engine;
            comando_engine = 0;
            central_actual = central_conectada;
            claves_actual = claves_mal;
            pthread_mutex_unlock(&mutex_estado_monitor);

            if (comando_actual == 1)
            {
                consulta = "DETENER_FUGA";
            }
            else if (comando_actual == 2)
            {
                consulta = "RESTABLECER";
            }

            char mensaje_engine[160];
            const char *estado_central = "CENTRAL_KO";
            if (central_actual) {
                estado_central = "CENTRAL_OK";
            } else if (claves_actual) {
                estado_central = "CENTRAL_CLAVES_MAL"; // así el Engine también enseña el error de claves
            }
            // en cada ping le paso al Engine la clave que me dio Central (va por el socket local del mismo PC)
            char clave_b64[64] = "SIN_CLAVE";
            pthread_mutex_lock(&mutex_estado_monitor);
            if (tiene_clave) {
                base64_codificar(clave_estacion, CLAVE_BYTES, clave_b64, sizeof(clave_b64));
            }
            pthread_mutex_unlock(&mutex_estado_monitor);
            snprintf(mensaje_engine, sizeof(mensaje_engine), "%s#%s#%s\n", consulta, estado_central, clave_b64);
            enviados = write(s_engine_cliente, mensaje_engine, strlen(mensaje_engine));
            if (enviados <= 0)
            {
                fprintf(stderr, "[MONITOR] Error al enviar comprobacion a WM_WS_E (desconexion). Notificando AVERIA...\n");
                pthread_mutex_lock(&mutex_estado_monitor);
                engine_conectado = 0;
                en_fuga = 1;
                pthread_mutex_unlock(&mutex_estado_monitor);
                snprintf(mensaje_central, sizeof(mensaje_central), "AVERIA#%s#ENGINE_DESCONECTADO\n", id_estacion);
                enviar_trama_central(mensaje_central, respuesta_central, sizeof(respuesta_central));
                close(s_engine_cliente);
                s_engine_cliente = -1;
                break;
            }

            recibidos = read(s_engine_cliente, buffer, sizeof(buffer) - 1);
            // si el Engine no responde o cierra la conexión lo doy por averiado y aviso a Central
            if (recibidos <= 0)
            {
                fprintf(stderr, "[MONITOR] Sin respuesta de WM_WS_E (desconexion). Notificando AVERIA...\n");
                pthread_mutex_lock(&mutex_estado_monitor);
                engine_conectado = 0;
                en_fuga = 1;
                pthread_mutex_unlock(&mutex_estado_monitor);
                snprintf(mensaje_central, sizeof(mensaje_central), "AVERIA#%s#ENGINE_DESCONECTADO\n", id_estacion);
                enviar_trama_central(mensaje_central, respuesta_central, sizeof(respuesta_central));
                close(s_engine_cliente);
                s_engine_cliente = -1;
                break;
            }

            buffer[recibidos] = '\0';
            buffer[strcspn(buffer, "\r\n")] = '\0';

            int fuga_actual;
            pthread_mutex_lock(&mutex_estado_monitor);
            fuga_actual = en_fuga;
            pthread_mutex_unlock(&mutex_estado_monitor);

            // solo aviso en el cambio a fuga (!fuga_actual), no en cada ping, para no repetir la avería en Central
            if ((strcmp(buffer, "KO") == 0 || strcmp(buffer, "FUGA") == 0) && !fuga_actual)
            {
                printf("[MONITOR] Recibido %s desde WM_WS_E. Enviando AVERIA a WM_Central...\n", buffer);
                pthread_mutex_lock(&mutex_estado_monitor);
                en_fuga = 1;
                pthread_mutex_unlock(&mutex_estado_monitor);
                snprintf(mensaje_central, sizeof(mensaje_central), "AVERIA#%s#FUGA\n", id_estacion);
                enviar_trama_central(mensaje_central, respuesta_central, sizeof(respuesta_central));
            }
            else if (strcmp(buffer, "OK") == 0 && fuga_actual)
            {
                // el Engine vuelve a OK: aviso REPARADO y solo limpio en_fuga si Central lo confirma
                printf("[MONITOR] Recibido OK desde WM_WS_E. Enviando REPARADO a WM_Central...\n");
                snprintf(mensaje_central, sizeof(mensaje_central), "REPARADO#%s\n", id_estacion);
                if (enviar_trama_central(mensaje_central, respuesta_central, sizeof(respuesta_central)) == 0)
                {
                    pthread_mutex_lock(&mutex_estado_monitor);
                    en_fuga = 0;
                    pthread_mutex_unlock(&mutex_estado_monitor);
                }
            }

            sleep(1);
        }
    }
    return NULL;
}

// aquí voy guardando la respuesta del Registry, libcurl la da a trozos
struct respuesta_http {
    char datos[1024];
    size_t usado;
};

// libcurl llama a esto con cada trozo de la respuesta
size_t guardar_respuesta(char *trozo, size_t tam, size_t n, void *destino)
{
    struct respuesta_http *r = (struct respuesta_http *)destino;
    size_t bytes = tam * n;
    size_t caben = sizeof(r->datos) - 1 - r->usado;
    if (bytes > caben) {
        bytes = caben; // las respuestas son cortas, si no cabe se recorta
    }
    memcpy(r->datos + r->usado, trozo, bytes);
    r->usado += bytes;
    r->datos[r->usado] = '\0';
    return tam * n;
}

// lee la credencial guardada al darme de alta, 0 si la hay
int leer_credencial(char *credencial, size_t tam)
{
    FILE *f = fopen(ruta_credencial, "r");
    if (f == NULL) {
        return -1;
    }
    int leida = fgets(credencial, (int)tam, f) != NULL;
    fclose(f);
    if (!leida) {
        return -1;
    }
    credencial[strcspn(credencial, "\r\n")] = '\0';
    if (credencial[0] == '\0') {
        return -1;
    }
    return 0;
}

// petición https al Registry, devuelve el código http (201, 404...) o 0 si no conecta
// sufijo: "" para la estación o "/token" para pedir el token de Central
long peticion_registry(const char *metodo, const char *sufijo, const char *cuerpo_json, struct respuesta_http *respuesta)
{
    char url[512];
    char cabecera[320];
    char credencial[256];
    long codigo = 0;
    struct curl_slist *cabeceras = NULL;
    CURL *curl = curl_easy_init();
    if (curl == NULL) {
        return 0;
    }
    respuesta->usado = 0;
    respuesta->datos[0] = '\0';
    snprintf(url, sizeof(url), "%s/registry/estaciones/%s%s", url_registry, id_estacion, sufijo);
    curl_easy_setopt(curl, CURLOPT_URL, url);
    curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, metodo);
    // me autentico en el Registry: con mi credencial si la tengo y con la clave de alta (REGISTRY_CLAVE) si me la dan
    if (leer_credencial(credencial, sizeof(credencial)) == 0) {
        snprintf(cabecera, sizeof(cabecera), "Authorization: Bearer %s", credencial);
        cabeceras = curl_slist_append(cabeceras, cabecera);
    }
    if (getenv("REGISTRY_CLAVE") != NULL) {
        snprintf(cabecera, sizeof(cabecera), "X-API-Key: %s", getenv("REGISTRY_CLAVE"));
        cabeceras = curl_slist_append(cabeceras, cabecera);
    }
    OPENSSL_cleanse(credencial, sizeof(credencial));
    OPENSSL_cleanse(cabecera, sizeof(cabecera));
    if (cuerpo_json != NULL) {
        cabeceras = curl_slist_append(cabeceras, "Content-Type: application/json");
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, cuerpo_json);
    }
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, cabeceras);
    // compruebo que el certificado es el del Registry y que el nombre coincide (nunca lo desactivo)
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 1L);
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 2L);
    if (ca_registry != NULL) {
        curl_easy_setopt(curl, CURLOPT_CAINFO, ca_registry); // cert.pem autofirmado del Registry
    }
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 5L);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, guardar_respuesta);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, respuesta);

    CURLcode resultado = curl_easy_perform(curl);
    if (resultado == CURLE_OK) {
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &codigo);
    } else {
        fprintf(stderr, "[MONITOR] WM_Registry no responde (%s): %s\n", url_registry, curl_easy_strerror(resultado));
    }
    curl_slist_free_all(cabeceras);
    curl_easy_cleanup(curl);
    return codigo;
}

// saca un campo de texto de un json sencillo: "credencial":"abc" -> abc
int leer_campo_json(const char *json, const char *campo, char *valor, size_t tam)
{
    char patron[64];
    snprintf(patron, sizeof(patron), "\"%s\":\"", campo);
    const char *inicio = strstr(json, patron);
    if (inicio == NULL) {
        return -1;
    }
    inicio += strlen(patron);
    const char *fin = strchr(inicio, '"');
    if (fin == NULL || fin == inicio || (size_t)(fin - inicio) >= tam) {
        return -1;
    }
    memcpy(valor, inicio, fin - inicio);
    valor[fin - inicio] = '\0';
    return 0;
}

// guarda la credencial en un fichero con permisos 600 (solo lo lee el usuario)
int guardar_credencial(const char *credencial)
{
    mkdir("ws_data", 0700);
    int fd = open(ruta_credencial, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd == -1) {
        return -1;
    }
    fchmod(fd, 0600); // por si ya existía con otros permisos
    size_t n = strlen(credencial);
    int ok = write(fd, credencial, n) == (ssize_t)n && write(fd, "\n", 1) == 1;
    close(fd);
    if (!ok) {
        return -1;
    }
    return 0;
}

// opción 3 del menú: alta en el Registry por https y guardo la credencial
void alta_registry(void)
{
    char ubicacion_json[256];
    char cuerpo[320];
    char credencial[256];
    struct respuesta_http respuesta;
    size_t j = 0;

    // escapo comillas y barras para no romper el json
    for (size_t i = 0; ubicacion[i] != '\0' && j < sizeof(ubicacion_json) - 2; i++) {
        if (ubicacion[i] == '"' || ubicacion[i] == '\\') {
            ubicacion_json[j++] = '\\';
        }
        ubicacion_json[j++] = ubicacion[i];
    }
    ubicacion_json[j] = '\0';
    snprintf(cuerpo, sizeof(cuerpo), "{\"ubicacion\":\"%s\"}", ubicacion_json);

    printf("[MONITOR] Solicitando alta de %s en WM_Registry (%s)...\n", id_estacion, url_registry);
    long codigo = peticion_registry("POST", "", cuerpo, &respuesta);
    if (codigo == 201) {
        if (leer_campo_json(respuesta.datos, "credencial", credencial, sizeof(credencial)) != 0) {
            fprintf(stderr, "[MONITOR] El Registry dio el alta pero su respuesta no trae la credencial.\n");
        } else if (guardar_credencial(credencial) != 0) {
            fprintf(stderr, "[MONITOR] Alta hecha, pero no se pudo guardar la credencial en %s\n", ruta_credencial);
        } else {
            printf("[MONITOR] Alta correcta. Credencial guardada en %s\n", ruta_credencial); // la credencial nunca se imprime
        }
    } else if (codigo == 409) {
        printf("[MONITOR] %s ya estaba dada de alta en WM_Registry. Si se perdio la credencial, hay que darla de baja y de alta otra vez.\n", id_estacion);
    } else if (codigo == 401) {
        fprintf(stderr, "[MONITOR] WM_Registry no acepta el alta: falta la clave de alta (variable REGISTRY_CLAVE) o no es valida.\n");
    } else if (codigo != 0) {
        fprintf(stderr, "[MONITOR] WM_Registry respondio %ld: %s\n", codigo, respuesta.datos);
    }
}

// opción 4 del menú: baja en el Registry y borro la credencial local
void baja_registry(void)
{
    struct respuesta_http respuesta;
    printf("[MONITOR] Solicitando baja de %s en WM_Registry (%s)...\n", id_estacion, url_registry);
    long codigo = peticion_registry("DELETE", "", NULL, &respuesta);
    if (codigo == 200) {
        unlink(ruta_credencial);
        printf("[MONITOR] Baja correcta en WM_Registry. Credencial local borrada.\n");
    } else if (codigo == 404) {
        unlink(ruta_credencial);
        printf("[MONITOR] %s no estaba dada de alta en WM_Registry.\n", id_estacion);
    } else if (codigo != 0) {
        fprintf(stderr, "[MONITOR] WM_Registry respondio %ld: %s\n", codigo, respuesta.datos);
    }
}

// opción 5: pido un token caducable al Registry y con él me autentico en Central, que me da mi clave
// el token no viaja: mando AUTH#<id>#<datos cifrados con una clave sacada del token>
int autenticar_central(void)
{
    struct respuesta_http respuesta;
    char token[128];
    char credencial[256];
    if (leer_credencial(credencial, sizeof(credencial)) != 0) {
        fprintf(stderr, "[MONITOR] Sin credencial del Registry: primero hay que darse de alta (opcion 3).\n");
        return -1;
    }
    OPENSSL_cleanse(credencial, sizeof(credencial));
    long codigo = peticion_registry("POST", "/token", "{}", &respuesta);
    if (codigo == 403) {
        fprintf(stderr, "[MONITOR] WM_Registry deniega la autenticacion: %s no esta registrada.\n", id_estacion);
        unlink(ruta_credencial); // mi credencial ya no vale, así en el siguiente intento me doy de alta otra vez
        return -1;
    } else if (codigo == 401) {
        fprintf(stderr, "[MONITOR] WM_Registry deniega la autenticacion: la credencial no es valida.\n");
        return -1;
    } else if (codigo != 201 || leer_campo_json(respuesta.datos, "token", token, sizeof(token)) != 0) {
        if (codigo != 0) {
            fprintf(stderr, "[MONITOR] WM_Registry respondio %ld al pedir el token.\n", codigo);
        }
        return -1;
    }

    unsigned char clave_token[CLAVE_BYTES];
    char texto[160];
    char datos[512];
    char mensaje[700];
    char respuesta_central[1024];
    clave_de_token(token, clave_token);
    OPENSSL_cleanse(token, sizeof(token));
    snprintf(texto, sizeof(texto), "AUTH#%s", id_estacion);
    if (cifrar(clave_token, id_estacion, texto, datos, sizeof(datos)) < 0) {
        return -1;
    }
    snprintf(mensaje, sizeof(mensaje), "AUTH#%s#%s\n", id_estacion, datos);
    clave_auth = clave_token;
    int resultado = enviar_trama_central(mensaje, respuesta_central, sizeof(respuesta_central));
    clave_auth = NULL;
    OPENSSL_cleanse(clave_token, sizeof(clave_token));
    if (resultado != 0) {
        fprintf(stderr, "[MONITOR] WM_Central no ha aceptado la autenticacion.\n");
        return -1;
    }
    // respuesta: STATUS#OK#<clave en base64>
    unsigned char clave_nueva[64];
    if (base64_decodificar(respuesta_central + 10, clave_nueva, sizeof(clave_nueva)) != CLAVE_BYTES) {
        fprintf(stderr, "[MONITOR] La respuesta de WM_Central no trae una clave valida.\n");
        return -1;
    }
    pthread_mutex_lock(&mutex_estado_monitor);
    memcpy(clave_estacion, clave_nueva, CLAVE_BYTES);
    tiene_clave = 1;
    clave_cambiada = 0;
    pthread_mutex_unlock(&mutex_estado_monitor);
    OPENSSL_cleanse(clave_nueva, sizeof(clave_nueva));
    OPENSSL_cleanse(respuesta_central, sizeof(respuesta_central));
    printf("[MONITOR] Autenticada en WM_Central con el token del Registry: clave de cifrado recibida.\n");
    return 0;
}

// opción 6: cambio mi clave solo en este lado para ver el error de comunicación; otra vez la deja bien
void simular_cambio_clave(void)
{
    pthread_mutex_lock(&mutex_estado_monitor);
    if (!tiene_clave) {
        pthread_mutex_unlock(&mutex_estado_monitor);
        printf("[MONITOR] No hay clave todavia: primero hay que autenticarse (opcion 5).\n");
        return;
    }
    if (!clave_cambiada) {
        memcpy(clave_original, clave_estacion, CLAVE_BYTES);
        clave_estacion[0] ^= 0xFF; // con un byte distinto ya no se entiende con Central
        clave_cambiada = 1;
        printf("[MONITOR] Clave cambiada solo en la estacion: Central ya no entendera sus mensajes (opcion 6 para dejarla bien).\n");
    } else {
        memcpy(clave_estacion, clave_original, CLAVE_BYTES);
        clave_cambiada = 0;
        printf("[MONITOR] Clave restaurada: la comunicacion con Central se recupera.\n");
    }
    pthread_mutex_unlock(&mutex_estado_monitor);
}

// registra el Monitor y arranca sus hilos de comunicación
int main(int argc, char *argv[])
{
    char mensaje[1024];
    char respuesta[1024];
    int intentos = 0;

    setbuf(stdout, NULL);
    signal(SIGINT, finalizar);

    if (argc != 6)
    {
        fprintf(stderr, "Error. Faltan parametros de conexion y registro.\n");
        fprintf(stderr, "Sintaxis: %s <ip_central> <puerto_central> <puerto_local_engine> <id_estacion> <ubicacion>\n", argv[0]);
        fprintf(stderr, "Ejemplo : %s 127.0.0.1 8080 9090 WS-01 \"River Park\"\n", argv[0]);
        fprintf(stderr, "Variables: REGISTRY_URL=https://host:8443, REGISTRY_CA=cert.pem y REGISTRY_CLAVE=<clave de alta> para WM_Registry\n");
        return 1;
    }

    servidor_ip = argv[1];
    servidor_puerto = argv[2];
    puerto_local_engine = argv[3];
    id_estacion = argv[4];
    ubicacion = argv[5];

    // el Registry por defecto está con Central en el puerto 8443
    curl_global_init(CURL_GLOBAL_DEFAULT); // una sola vez y antes de crear los hilos
    if (getenv("REGISTRY_URL") != NULL) {
        snprintf(url_registry, sizeof(url_registry), "%s", getenv("REGISTRY_URL"));
    } else {
        snprintf(url_registry, sizeof(url_registry), "https://%s:8443", servidor_ip);
    }
    size_t largo_url = strlen(url_registry);
    if (largo_url > 0 && url_registry[largo_url - 1] == '/') {
        url_registry[largo_url - 1] = '\0'; // así no queda "//registry" en la ruta
    }
    ca_registry = getenv("REGISTRY_CA");
    snprintf(ruta_credencial, sizeof(ruta_credencial), "ws_data/%s_credencial.txt", id_estacion);

    // al arrancar: si no tengo credencial me doy de alta y luego me autentico en Central
    // Registry y Central pueden tardar en arrancar, por eso lo intento hasta 20 veces cada 1 s
    printf("Autenticando [%s - %s] con WM_Registry (%s) y WM_Central (%s:%s)...\n", id_estacion, ubicacion, url_registry, servidor_ip, servidor_puerto);
    while (intentos < 20)
    {
        if (access(ruta_credencial, F_OK) != 0) {
            alta_registry();
        }
        if (access(ruta_credencial, F_OK) == 0 && autenticar_central() == 0)
        {
            break;
        }
        intentos++;
        printf("Reintentando en 1 segundo (%d/20)...\n", intentos);
        sleep(1);
    }

    if (intentos == 20)
    {
        fprintf(stderr, "[MONITOR] No se pudo autenticar en WM_Central. Usa el menu (opciones 3 y 5) para volver a intentarlo.\n");
    }

    pthread_t th_engine;
    pthread_t th_latido;
    // un hilo para los latidos a Central y otro para atender al Engine; el menú queda en el hilo principal
    pthread_create(&th_latido, NULL, hilo_latido_central, NULL);
    pthread_create(&th_engine, NULL, hilo_servidor_engine, NULL);

    char opcion[16];
    while (1)
    {
        printf("\n--- MENU MONITOR (%s - %s) ---\n", id_estacion, ubicacion);
        const char *estado_actual = "DISPONIBLE (OK)";
        int fuga_actual;
        pthread_mutex_lock(&mutex_estado_monitor);
        fuga_actual = en_fuga;
        pthread_mutex_unlock(&mutex_estado_monitor);
        if (fuga_actual) {
            estado_actual = "AVERIADA (FUGA)";
        }
        printf("Estado actual: %s\n", estado_actual);
        if (access(ruta_credencial, F_OK) == 0) {
            printf("WM_Registry: dada de alta (credencial guardada)\n");
        } else {
            printf("WM_Registry: sin credencial\n");
        }
        pthread_mutex_lock(&mutex_estado_monitor);
        if (!tiene_clave) {
            printf("WM_Central: sin autenticar (o clave revocada)\n");
        } else if (clave_cambiada) {
            printf("WM_Central: autenticada, pero con la clave cambiada a proposito\n");
        } else {
            printf("WM_Central: autenticada (clave de cifrado propia)\n");
        }
        pthread_mutex_unlock(&mutex_estado_monitor);
        printf("1. Notificar AVERIA manualmente a WM_Central\n");
        printf("2. Notificar REPARADO manualmente a WM_Central\n");
        printf("3. Darse de alta en WM_Registry\n");
        printf("4. Darse de baja en WM_Registry\n");
        printf("5. Autenticarse en WM_Central (token del Registry y clave nueva)\n");
        printf("6. Cambiar/restaurar la clave solo en la estacion (probar el error de claves)\n");
        printf("Seleccione opcion: ");

        if (fgets(opcion, sizeof(opcion), stdin) == NULL)
        {
            sleep(1);
            continue;
        }

        int op = atoi(opcion);
        if (op == 1)
        {
            snprintf(mensaje, sizeof(mensaje), "AVERIA#%s\n", id_estacion);
            if (enviar_trama_central(mensaje, respuesta, sizeof(respuesta)) == 0)
            {
                pthread_mutex_lock(&mutex_estado_monitor);
                en_fuga = 1;
                comando_engine = 1;
                pthread_mutex_unlock(&mutex_estado_monitor);
            }
        }
        else if (op == 2)
        {
            snprintf(mensaje, sizeof(mensaje), "REPARADO#%s\n", id_estacion);
            if (enviar_trama_central(mensaje, respuesta, sizeof(respuesta)) == 0)
            {
                pthread_mutex_lock(&mutex_estado_monitor);
                en_fuga = 0;
                comando_engine = 2;
                pthread_mutex_unlock(&mutex_estado_monitor);
            }
        }
        else if (op == 3)
        {
            alta_registry();
        }
        else if (op == 4)
        {
            baja_registry();
        }
        else if (op == 5)
        {
            autenticar_central();
        }
        else if (op == 6)
        {
            simular_cambio_clave();
        }
    }

    return 0;
}
