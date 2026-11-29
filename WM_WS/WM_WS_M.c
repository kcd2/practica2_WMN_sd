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
#include "../comun/cifrado.h"

char *servidor_ip;
char *servidor_puerto;
char *puerto_local_engine;
char *id_estacion;
char *ubicacion;

char url_registry[256];         // https://<central>:8443 o lo que diga REGISTRY_URL
const char *ca_registry = NULL; // certificado del Registry (REGISTRY_CA); sin él se usan las CA del sistema
char ruta_credencial[256];      // ws_data/<id>_credencial.txt

int s_local_servidor = -1;
int s_engine_cliente = -1;
int engine_conectado = 0;
int en_fuga = 0;        // 0 = DISPONIBLE, 1 = FUGA
int comando_engine = 0; // 0 = PING normal, 1 = DETENER_FUGA, 2 = RESTABLECER
int central_conectada = 0;
unsigned char clave_estacion[CLAVE_BYTES]; // clave con la que se cifra lo que se habla con Central (#26)
pthread_mutex_t mutex_estado_monitor = PTHREAD_MUTEX_INITIALIZER;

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
    // #26: todo lo que va a Central sale cifrado con la clave de la estación (ENC#<id>#<base64>), menos el
    // REGISTRO, que es la autenticación (con la #21 será el reto-respuesta)
    int cifrada = strncmp(mensaje, "REGISTRO#", 9) != 0;
    char trama[2048];
    const char *a_enviar = mensaje;
    if (cifrada) {
        char texto[1024];
        char datos[1600];
        snprintf(texto, sizeof(texto), "%s", mensaje);
        texto[strcspn(texto, "\r\n")] = '\0';
        if (cifrar(clave_estacion, id_estacion, texto, datos, sizeof(datos)) < 0) {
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

    if (recibidos == -1)
    {
        if (!es_latido) {
            fprintf(stderr, "Error recibiendo respuesta de WM_Central\n");
        }
        pthread_mutex_lock(&mutex_estado_monitor);
        central_conectada = 0;
        pthread_mutex_unlock(&mutex_estado_monitor);
        close(s);
        return -1;
    }
    respuesta[recibidos] = '\0';
    if (cifrada) {
        // la respuesta también llega cifrada con nuestra clave; si no se puede descifrar, no nos fiamos de ella
        char prefijo[160];
        char claro[512];
        snprintf(prefijo, sizeof(prefijo), "ENC#%s#", id_estacion);
        respuesta[strcspn(respuesta, "\r\n")] = '\0';
        size_t largo_prefijo = strlen(prefijo);
        if (strncmp(respuesta, prefijo, largo_prefijo) != 0 ||
            descifrar(clave_estacion, id_estacion, respuesta + largo_prefijo, claro, sizeof(claro)) < 0) {
            if (!es_latido) {
                fprintf(stderr, "[MONITOR] Respuesta de WM_Central no valida o sin cifrar: %s\n", respuesta);
            }
            pthread_mutex_lock(&mutex_estado_monitor);
            central_conectada = 0;
            pthread_mutex_unlock(&mutex_estado_monitor);
            close(s);
            return -1;
        }
        snprintf(respuesta, tam_respuesta, "%s", claro);
    }
    if (!es_latido) {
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
    pthread_mutex_unlock(&mutex_estado_monitor);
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
        pthread_mutex_lock(&mutex_estado_monitor);
        fuga_actual = en_fuga;
        engine_activo = engine_conectado;
        pthread_mutex_unlock(&mutex_estado_monitor);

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
            pthread_mutex_lock(&mutex_estado_monitor);
            comando_actual = comando_engine;
            comando_engine = 0;
            central_actual = central_conectada;
            pthread_mutex_unlock(&mutex_estado_monitor);

            if (comando_actual == 1)
            {
                consulta = "DETENER_FUGA";
            }
            else if (comando_actual == 2)
            {
                consulta = "RESTABLECER";
            }

            char mensaje_engine[128];
            const char *estado_central = "CENTRAL_KO";
            if (central_actual) {
                estado_central = "CENTRAL_OK";
            }
            snprintf(mensaje_engine, sizeof(mensaje_engine), "%s#%s\n", consulta, estado_central);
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

// libcurl entrega la respuesta del Registry por trozos: la vamos guardando aquí
struct respuesta_http {
    char datos[1024];
    size_t usado;
};

size_t guardar_respuesta(char *trozo, size_t tam, size_t n, void *destino)
{
    struct respuesta_http *r = (struct respuesta_http *)destino;
    size_t bytes = tam * n;
    size_t caben = sizeof(r->datos) - 1 - r->usado;
    if (bytes > caben) {
        bytes = caben; // las respuestas del Registry son cortas; si no cabe, se recorta
    }
    memcpy(r->datos + r->usado, trozo, bytes);
    r->usado += bytes;
    r->datos[r->usado] = '\0';
    return tam * n;
}

// petición HTTPS a WM_Registry. Devuelve el código HTTP (201, 404...) o 0 si no se pudo conectar
long peticion_registry(const char *metodo, const char *cuerpo_json, struct respuesta_http *respuesta)
{
    char url[512];
    long codigo = 0;
    struct curl_slist *cabeceras = NULL;
    CURL *curl = curl_easy_init();
    if (curl == NULL) {
        return 0;
    }
    respuesta->usado = 0;
    respuesta->datos[0] = '\0';
    snprintf(url, sizeof(url), "%s/registry/estaciones/%s", url_registry, id_estacion);
    curl_easy_setopt(curl, CURLOPT_URL, url);
    curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, metodo);
    if (cuerpo_json != NULL) {
        cabeceras = curl_slist_append(cabeceras, "Content-Type: application/json");
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, cabeceras);
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, cuerpo_json);
    }
    // canal seguro: se comprueba que el certificado es el del Registry y que coincide con el nombre del servidor.
    // No se desactiva nunca, porque entonces cualquiera podría hacerse pasar por el Registry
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
        fprintf(stderr, "[MONITOR] No se pudo conectar con WM_Registry (%s): %s\n", url_registry, curl_easy_strerror(resultado));
    }
    curl_slist_free_all(cabeceras);
    curl_easy_cleanup(curl);
    return codigo;
}

// saca el valor de un campo de texto de un JSON sencillo: "credencial":"abc" -> abc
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

// guarda la credencial en un fichero que solo puede leer el usuario (permisos 600) y fuera del repositorio
int guardar_credencial(const char *credencial)
{
    mkdir("ws_data", 0700);
    int fd = open(ruta_credencial, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd == -1) {
        return -1;
    }
    fchmod(fd, 0600); // por si el fichero ya existía con otros permisos
    size_t n = strlen(credencial);
    int ok = write(fd, credencial, n) == (ssize_t)n && write(fd, "\n", 1) == 1;
    close(fd);
    if (!ok) {
        return -1;
    }
    return 0;
}

// opción del menú: alta en WM_Registry por HTTPS y guardado de la credencial que devuelve
void alta_registry(void)
{
    char ubicacion_json[256];
    char cuerpo[320];
    char credencial[256];
    struct respuesta_http respuesta;
    size_t j = 0;

    // la ubicación va dentro de un JSON: escapamos comillas y barras para no romperlo
    for (size_t i = 0; ubicacion[i] != '\0' && j < sizeof(ubicacion_json) - 2; i++) {
        if (ubicacion[i] == '"' || ubicacion[i] == '\\') {
            ubicacion_json[j++] = '\\';
        }
        ubicacion_json[j++] = ubicacion[i];
    }
    ubicacion_json[j] = '\0';
    snprintf(cuerpo, sizeof(cuerpo), "{\"ubicacion\":\"%s\"}", ubicacion_json);

    printf("[MONITOR] Solicitando alta de %s en WM_Registry (%s)...\n", id_estacion, url_registry);
    long codigo = peticion_registry("POST", cuerpo, &respuesta);
    if (codigo == 201) {
        if (leer_campo_json(respuesta.datos, "credencial", credencial, sizeof(credencial)) != 0) {
            fprintf(stderr, "[MONITOR] El Registry dio el alta pero su respuesta no trae la credencial.\n");
        } else if (guardar_credencial(credencial) != 0) {
            fprintf(stderr, "[MONITOR] Alta hecha, pero no se pudo guardar la credencial en %s\n", ruta_credencial);
        } else {
            printf("[MONITOR] Alta correcta. Credencial guardada en %s\n", ruta_credencial); // nunca se imprime la credencial
        }
    } else if (codigo == 409) {
        printf("[MONITOR] %s ya estaba dada de alta en WM_Registry. Si se perdio la credencial, hay que darla de baja y de alta otra vez.\n", id_estacion);
    } else if (codigo != 0) {
        fprintf(stderr, "[MONITOR] WM_Registry respondio %ld: %s\n", codigo, respuesta.datos);
    }
}

// opción del menú: baja en WM_Registry; la credencial local se borra porque ya no sirve
void baja_registry(void)
{
    struct respuesta_http respuesta;
    printf("[MONITOR] Solicitando baja de %s en WM_Registry (%s)...\n", id_estacion, url_registry);
    long codigo = peticion_registry("DELETE", NULL, &respuesta);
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
        fprintf(stderr, "Opcional: REGISTRY_URL=https://host:8443 y REGISTRY_CA=cert.pem para WM_Registry\n");
        return 1;
    }

    servidor_ip = argv[1];
    servidor_puerto = argv[2];
    puerto_local_engine = argv[3];
    id_estacion = argv[4];
    ubicacion = argv[5];

    // WM_Registry: por defecto está junto a Central en el puerto 8443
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

    clave_de_prueba(clave_estacion); // #21: la clave llegará de Central al autenticarse; de momento, la de prueba

    snprintf(mensaje, sizeof(mensaje), "REGISTRO#%s#%s\n", id_estacion, ubicacion);
    printf("Intentando registrar [%s - %s] en %s:%s...\n", id_estacion, ubicacion, servidor_ip, servidor_puerto);

    // Central puede tardar en arrancar, por eso reintento el registro hasta 20 veces cada 1 s
    while (intentos < 20)
    {
        if (enviar_trama_central(mensaje, respuesta, sizeof(respuesta)) == 0)
        {
            printf("Registro finalizado con exito.\n");
            break;
        }
        intentos++;
        printf("Reintentando conexion con WM_Central en 1 segundo (%d/20)...\n", intentos);
        sleep(1);
    }

    if (intentos == 20)
    {
        fprintf(stderr, "Error critico: No se pudo conectar con WM_Central tras 20 intentos.\n");
        return 1;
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
        printf("1. Notificar AVERIA manualmente a WM_Central\n");
        printf("2. Notificar REPARADO manualmente a WM_Central\n");
        printf("3. Darse de alta en WM_Registry\n");
        printf("4. Darse de baja en WM_Registry\n");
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
    }

    return 0;
}
