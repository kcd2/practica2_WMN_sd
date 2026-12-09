# WaterManagement

Práctica de Sistemas Distribuidos (curso 26/27, Universidad de Alicante) realizada por Keilyn Yuranis Conde Dávila y Dana Nahiara Meza Castañeda.

Sistema distribuido para simular y supervisar una red de estaciones de riego. Está compuesto por una Central, aplicaciones de operario (FO) y dos procesos por estación: Monitor (WS_M) y Engine (WS_E). Central almacena el estado de la red en SQLite; los componentes intercambian peticiones y eventos mediante Apache Kafka y sockets TCP. Los módulos de la Release 1 están escritos en C y los nuevos de la Release 2 (WM_Registry, API_Central, WM_W y Front) en Node.js.

![Arquitectura](arquitectura_release2.png)

## Estructura del repositorio

```
WM_Central/WM_Central.c   Central: sockets, Kafka, SQLite, menú y panel web
WM_WS/WM_WS_M.c           Monitor de estación
WM_WS/WM_WS_E.c           Engine de estación (riego y telemetría)
WM_FO/WM_FO.c             Aplicación del operario
dashboard/index.html      Panel de monitorización que sirve Central
config/estaciones.txt     Estaciones autorizadas (ID#Ubicación)
config/operarios.txt      Operarios autorizados (ID#Nombre)
rutinas.txt               Estaciones que pide el FO en modo automático
Dockerfile*               Imágenes de Central, FO, Monitor y Engine
docker-compose.yml        Escenario completo en local
prompts/prompts.md        Consultas de referencia usadas durante el desarrollo
```

## Componentes

- `WM_Central/WM_Central.c`: registra y supervisa estaciones, procesa peticiones, mantiene la base de datos y sirve el panel web.
- `WM_FO/WM_FO.c`: aplicación de operario para consultar estaciones y solicitar riegos.
- `WM_WS/WM_WS_M.c`: monitor de estación; comunica su registro, latidos e incidencias a Central y comprueba el estado del Engine.
- `WM_WS/WM_WS_E.c`: ejecuta las órdenes de riego, genera telemetría y comunica el resultado del servicio.
- `dashboard/index.html`: panel de monitorización de Central.
- `config/estaciones.txt`: estaciones autorizadas, con formato `ID#Ubicación`.
- `config/operarios.txt`: operarios autorizados, con formato `ID#Nombre`.
- `prompts/prompts.md`: consultas de referencia relacionadas con el desarrollo y la depuración del sistema.

### WM_Central

Es el núcleo del sistema. Atiende a los Monitor por sockets TCP (un hilo por conexión, así puede atender a varias estaciones a la vez; con fork el hijo podía quedarse bloqueado dentro de SQLite porque Central ya tiene otros hilos abiertos) y procesa por Kafka las peticiones de los operarios y los eventos de los Engine. Internamente lanza varios hilos: consumidor de Kafka, publicador de mensajes pendientes, vigilancia de latidos, menú y panel HTTP.

Menú de Central:

1. Iniciar riego manualmente en una estación (pide también cuántos segundos dura).
2. Bloquear una estación (pasa a `FUERA_SERVICIO` y se detiene el riego en curso).
3. Activar una estación bloqueada.
4. Revocar las claves de una estación (queda `FUERA_SERVICIO` hasta que su Monitor se autentique de nuevo).

En todas las opciones se puede indicar el ID de una estación o `TODAS`.

Las mismas órdenes se pueden dar desde el panel web (apartado *Mando de Central*). Es la forma de usarlas cuando Central está en Railway, porque allí el contenedor no tiene teclado y el menú de consola se desactiva.

Alertas de clima: WM_W las crea y las cancela con API_Central (tabla `alertas`), y Central las revisa cada segundo:

- Una estación disponible con alerta pasa a `FUERA_SERVICIO` y su Engine recibe `ALERTA_CLIMA`.
- Si está regando, el riego termina con normalidad (el operario recibe su resumen) y después queda `FUERA_SERVICIO`.
- Mientras dura la alerta no se autoriza ningún riego en esa estación (el operario recibe `DENEGADO`) ni se puede activar.
- Al cancelarse la alerta, vuelven a `DISPONIBLE` solo las estaciones que paró el clima, y su Engine recibe `ACTIVAR_ESTACION`. Una fuga o un bloqueo hecho a mano se respetan.

### WM_WS_M (Monitor)

Al arrancar se registra en Central (reintenta hasta 20 veces, una por segundo, por si Central todavía no está levantada). Después:

- Envía un latido a Central cada segundo con el estado de la estación (`OK` o `FUGA`).
- Abre un puerto local al que se conecta el Engine y le envía una comprobación cada segundo. Si el Engine responde `KO` o se desconecta, avisa a Central de la avería.
- En cada comprobación le indica al Engine si Central está disponible, para que no acepte riegos nuevos si Central ha caído.

Menú del Monitor: notificar una avería manualmente o notificar que la estación está reparada. En la Release 2 tiene además alta y baja en WM_Registry, autenticarse en Central y cambiar la clave para probar el error (ver más abajo).

### WM_WS_E (Engine)

Recibe las órdenes de Central por Kafka y simula el riego: cada segundo calcula el caudal, acumula el volumen y publica la telemetría. Un riego dura los segundos que indique quien lo pide (el operario, que los pasa como parámetro al arrancar su FO; Central desde su menú o el panel, o la propia estación desde su menú) y termina antes si hay una fuga o una orden de parada. Al terminar publica un resumen (`FIN_RIEGO`) con el volumen, la duración y la causa (`NORMAL`, `FUGA`, `DETENIDO` o `ENGINE_DESCONECTADO`).

Menú del Engine:

1. Provocar una fuga (el Monitor la detecta en la siguiente comprobación).
2. Reparar la fuga.
3. Iniciar un riego manualmente desde la estación (pide los segundos que dura).
4. Finalizar el riego en curso.

### WM_FO (operario)

Recibe como parámetro los segundos que dura cada riego que pide; esa duración viaja en la petición hasta el Engine. Tiene dos modos:

- **Automático**: si recibe un fichero de rutinas, pide riego en cada estación del fichero, una detrás de otra, esperando 4 segundos entre un servicio y el siguiente.
- **Manual**: sin fichero, se escribe el ID de una estación para pedir riego, `listar` para ver las estaciones disponibles o `salir`.

Durante el riego el FO muestra la telemetría que le reenvía Central y, al terminar, el resumen del servicio. Si Central no responde en 15 segundos muestra un error y conserva la petición pendiente para retomarla al volver a arrancar.

### Panel web

Central sirve `dashboard/index.html` en el puerto HTTP. La página consulta `GET /api/status` cada segundo y muestra el estado de Central, la última petición o evento y una tabla con cada estación (estado, caudal, volumen y operario). La API devuelve un JSON con este formato:

```json
{
  "central": "OPERATIVA",
  "ultima_peticion": "Operario OP-01 solicitó WS-01 -> AUTORIZADO",
  "stations": [
    { "id": "WS-01", "ubicacion": "Parque Principal", "estado": "REGANDO",
      "caudal": 330.0, "volumen": 27.5, "operario": "OP-01", "alerta": null }
  ]
}
```

Si la estación tiene una alerta de clima, `alerta` trae `motivo`, `ciudad` y `temperatura`, y el panel la muestra debajo de la ubicación.

Desde el apartado *Mando de Central* del panel se envían las órdenes con `POST /api/ordenes`:

```json
{ "accion": "INICIAR_RIEGO", "destino": "WS-01", "segundos": 120 }
```

`accion` puede ser `INICIAR_RIEGO`, `BLOQUEAR`, `ACTIVAR` o `REVOCAR`, y `destino` es el ID de una estación o `TODAS`. Para iniciar un riego también hay que indicar `segundos` (un entero entre 1 y 86400). Central ejecuta la misma función que el menú de consola (`ejecutar_orden_central`). La petición tiene que llevar en la cabecera `X-API-Key` la clave del panel, que Central compara con su variable de entorno `CLAVE_PANEL`; si la variable no está definida, el panel no acepta órdenes.

| Código | Cuándo |
|---|---|
| `200` | La orden se ha aplicado; devuelve en cuántas estaciones (`aplicadas` de `total`) |
| `400` | Falta `accion` o `destino`, o no son válidos |
| `401` | Falta la clave o no es correcta |
| `404` | La estación no existe |
| `409` | La estación existe, pero su estado no permite la orden (por ejemplo, regar en una que no está disponible o que tiene una alerta de clima) |

Cada orden queda en la auditoría: quién (`CENTRAL` con `PANEL` o `MENU`), desde qué IP, qué acción y en qué estación. También se anotan los intentos con una clave incorrecta.

## Estados de una estación

| Estado | Significado |
|---|---|
| `DESCONECTADA` | Central no recibe latidos del Monitor (estado inicial al arrancar Central) |
| `DISPONIBLE` | Conectada y lista para regar |
| `REGANDO` | Tiene un riego en curso |
| `FUGA` | El Monitor ha informado de una avería o el Engine se ha desconectado |
| `FUERA_SERVICIO` | Bloqueada desde el menú o el panel de Central, o por una alerta de clima |

Cuando una estación se desconecta, Central guarda el estado que tenía para restaurarlo cuando vuelvan a llegar latidos.

## Comunicaciones

Kafka se utiliza con estos tres topics:

- `wm_peticiones`: recibe solicitudes de FO y eventos del Engine, incluida la telemetría y el fin de riego.
- `wm_ordenes_ws`: distribuye órdenes de Central a los Engine.
- `wm_respuestas_fo`: entrega a FO las respuestas y los resultados procesados por Central.

Los topics contienen mensajes de texto con campos separados por `#`. La telemetría viaja como evento dentro de `wm_peticiones`.

Los sockets TCP cubren la comunicación entre Monitor y Central, y el enlace local entre Monitor y Engine. En el escenario Docker, Central escucha a los Monitor en el puerto `8080`; el panel HTTP de Central se publica en el puerto `8081`.

### Mensajes por socket

Monitor → Central (Central contesta `STATUS#OK#...` o `STATUS#ERROR#...`):

| Mensaje | Uso |
|---|---|
| `AUTH#<id>#<datos>` | Autenticación con el token del Registry; Central responde con la clave de la estación |
| `LATIDO#<id>#OK` / `LATIDO#<id>#FUGA` | Latido cada segundo |
| `AVERIA#<id>#FUGA` / `AVERIA#<id>#ENGINE_DESCONECTADO` | Avería detectada |
| `REPARADO#<id>` | La estación vuelve a estar bien |

Autenticación: el Monitor se da de alta en WM_Registry por HTTPS (`POST /registry/estaciones/<id>` con la clave de alta en `X-API-Key`) y guarda la credencial que le devuelve (el Registry solo guarda su hash). Para autenticarse en Central pide un token caducable (`POST /registry/estaciones/<id>/token` con `Authorization: Bearer <credencial>`; dura `TOKEN_SEGUNDOS`, 120 s por defecto, y sirve una sola vez). Una estación no registrada recibe `403`. Con el token manda a Central `AUTH#<id>#<datos>`, donde los datos son `AUTH#<id>` cifrado con una clave sacada del token (SHA-256), así el token no viaja por el socket. Si el token es suyo y no ha caducado, Central genera una clave AES-256 aleatoria, distinta para cada estación, la guarda en la tabla `credenciales` (nunca en el código) y se la devuelve cifrada con la clave del token.

Todos los demás mensajes y las respuestas de Central viajan cifrados con AES-256-GCM y la clave de la estación: `ENC#<id>#<base64(IV + mensaje cifrado + etiqueta)>`. Elegimos AES-256-GCM porque es el estándar actual, es rápido y la etiqueta detecta cualquier cambio en el mensaje (protege contra MITM); DES está roto, 3DES es lento y CBC/CTR no detectan modificaciones. El ID va en claro para que Central sepa con qué clave descifrar, pero también está protegido por la etiqueta. Central rechaza, sin tocar el estado de la estación, lo que llega sin cifrar, lo que no se puede descifrar y un mensaje que habla en nombre de otra estación, y lo anota en la auditoría con la IP. Si las claves no coinciden (opción 6 del Monitor), Central muestra `Imposible conectar con WS X. Mensajes no comprensibles.`, el Monitor y el Engine `Mensajes con WM_Central no comprensibles` y el Front el aviso; todo se recupera solo al volver a la clave buena.

Monitor ↔ Engine (socket local): el Monitor envía `PING`, `DETENER_FUGA` o `RESTABLECER`, después `#CENTRAL_OK` o `#CENTRAL_KO` y la clave de la estación en base64 (o `SIN_CLAVE`); el Engine responde `OK` o `KO`. El Engine no lee órdenes hasta tener la clave.

### Mensajes por Kafka

| Topic | Mensaje | Emisor |
|---|---|---|
| `wm_peticiones` | `<op>#<ws>#<segundos>#<ip_fo>` (petición de riego), `<op>#LISTAR#<ip_fo>` | FO |
| `wm_peticiones` | `TELEMETRIA#<ws>#<caudal>#<volumen>`, `FIN_RIEGO#<ws>#<volumen>#<segundos>#<causa>`, `<ws>#INICIO_RIEGO#MANUAL_WS` | Engine |
| `wm_ordenes_ws` | `<ws>#INICIAR_RIEGO#<op>#<segundos>`, `<ws>#FUERA_SERVICIO#DETENER_RIEGO`, `<ws>#ACTIVAR_ESTACION`, `<ws>#ALERTA_CLIMA` | Central |
| `wm_respuestas_fo` | `<op>#<ws>#AUTORIZADO`, `DENEGADO`, `ERROR_NO_EXISTE`, `ERROR_OPERARIO`, `ERROR_AVERIA`, `TELEMETRIA`, `FIN_RIEGO`, `LISTA` y `LISTA_FIN` | Central |

Los mensajes del Engine y las órdenes de Central van cifrados como `ENC#<ws>#<base64>` con la clave de esa estación (en la tabla están en claro solo para explicar su contenido). Los del FO van sin cifrar, como pide el enunciado, pero llevan la IP del FO (variable `FO_IP` o la de su interfaz de red) para la auditoría.

## Tiempos principales

- Latido del Monitor: cada 1 s. Central marca la estación como `DESCONECTADA` tras 15 s sin latidos.
- Al arrancar, el Monitor espera 10 s a que el Engine se reconecte antes de informar de una avería.
- Riego: los segundos que indique quien lo pide (en Compose, 300 s), con telemetría cada segundo.
- FO automático: 4 s entre servicios. El FO espera 15 s la respuesta de Central (120 s si la estación ha tenido una avería durante el riego).
- Si un FO, Engine o Central se cierra sin avisar, Kafka libera su grupo de consumo a los 6 s y la siguiente instancia vuelve a recibir mensajes.

## Ejecución local

Desde la raíz del repositorio, Docker Compose construye y arranca los servicios:

```bash
docker compose up --build -d
```

El panel está disponible en [http://localhost:8081](http://localhost:8081). La API que utiliza el panel es `GET /api/status`. Para dar órdenes desde el panel, antes de arrancar se define la clave en un fichero `.env` junto a `docker-compose.yml` (está en `.gitignore`, no se sube), con una línea como `CLAVE_PANEL=una-clave-larga`. Para seguir los mensajes de Central:

```bash
docker compose logs -f central
```

Para usar el menú de un componente hay que engancharse a su contenedor (para salir sin pararlo: `Ctrl+P` y después `Ctrl+Q`):

```bash
docker compose attach central
docker compose attach ws_e
docker compose attach fo_02
```

El escenario se detiene con:

```bash
docker compose down
```

La configuración actual de Compose incluye cuatro pares Monitor/Engine (`WS-01`, `WS-02`, `WS-03` y `WS-08`) y dos procesos FO (`OP-01` y `OP-02`). La base de datos de Central se conserva en el volumen `db_central` (en una carpeta de Windows SQLite va demasiado lento); FO, Monitor y Engine usan volúmenes independientes para sus datos locales. `OP-01` arranca en modo automático con `rutinas.txt` y `OP-02` en modo manual, los dos con riegos de 300 s. Para empezar de cero también con los datos locales de FO y Engine se puede usar `docker compose down -v`.

## Configuración

Central carga al inicio las identidades de `config/estaciones.txt` y `config/operarios.txt`. Los identificadores de estación y operario deben coincidir con los usados por los servicios de Compose. La lista `rutinas.txt` contiene también `WS-99`, que no figura entre las estaciones autorizadas y permite observar el rechazo de una solicitud.

Los ejecutables reciben sus direcciones y puertos mediante argumentos:

- Central: `central_app <puerto_tcp> <broker:puerto> [puerto_http]`. Si no se indica el puerto HTTP usa el 8081, o la variable `PORT` si existe (útil en Railway).
- Monitor: `WM_WS_M <host_central> <puerto_central> <puerto_local_engine> <id_ws> <ubicación>`.
- Engine: `WM_WS_E <broker:puerto> <host_monitor> <puerto_monitor> <id_ws>`.
- FO: `fo_app <broker:puerto> <id_operario> <segundos_riego> [fichero_rutinas]`.

Los nombres `broker`, `central` y los nombres de servicio de Compose resuelven dentro de la red Docker local. Para ejecutar componentes en equipos distintos, cada proceso necesita recibir la dirección de red alcanzable del servicio correspondiente.

## Compilación sin Docker

En Ubuntu hacen falta `gcc`, `librdkafka-dev`, `libsqlite3-dev`, `libssl-dev` y `libcurl4-openssl-dev`:

```bash
gcc -o central_app WM_Central/WM_Central.c comun/cifrado.c -lsqlite3 -lrdkafka -lpthread -lcrypto
gcc -o WM_WS_M WM_WS/WM_WS_M.c comun/cifrado.c -lpthread -lcurl -lcrypto
gcc -o WM_WS_E WM_WS/WM_WS_E.c comun/cifrado.c -lrdkafka -lpthread -lcrypto
gcc -o fo_app WM_FO/WM_FO.c -lrdkafka
```

Central debe ejecutarse desde la raíz del repositorio para encontrar `config/` y `dashboard/`.

## Persistencia local

Central mantiene en SQLite el estado de las estaciones y una cola de salida para los mensajes Kafka pendientes. Engine conserva eventos pendientes y el estado de un riego en sus datos locales; FO guarda la información necesaria para recuperar una operación pendiente. Estas persistencias permiten reintentar entregas después de reinicios. Un mensaje puede volver a publicarse si el proceso se interrumpe después de que Kafka lo acepte y antes de registrar la entrega localmente.

Más en detalle:

- **Central** no publica directamente en Kafka: guarda cada mensaje en la tabla `kafka_outbox` dentro de la misma transacción que el cambio de estado, y un hilo aparte lo publica y lo marca como entregado. Los offsets de `wm_peticiones` se confirman a mano solo cuando el resultado ya está guardado en la base de datos.
- **Engine** guarda la telemetría y el fin de riego en un fichero de salida antes de publicarlos, y lleva un diario del riego (`ACTIVE`, `FIN_PENDING`, `FIN_SENT`). Si se cae regando, al volver envía el resumen con lo que llevaba regado. También guarda la partición y el offset de la última orden para no repetir un riego si Kafka se la vuelve a entregar.
- **FO** guarda en `fo_data/operacion_pendiente.txt` la estación y la línea del fichero por la que iba, de modo que al reiniciarse continúa donde lo dejó.
- Los productores usan `acks=all` e idempotencia para que Kafka confirme cada mensaje sin duplicarlo en los reintentos.

## Pruebas habituales

| Prueba | Resultado esperado |
|---|---|
| Pedir riego en una estación disponible | El FO recibe `AUTORIZADO`, ve la telemetría y al final el resumen |
| Pedir `WS-99` | Central responde `ERROR_NO_EXISTE` |
| Operario que no está en `operarios.txt` | Central responde `ERROR_OPERARIO` |
| Pedir una estación ocupada, bloqueada o con avería | Central responde `DENEGADO` |
| Opción 1 del Engine durante un riego | La estación pasa a `FUGA`, el riego se corta y el FO recibe el aviso |
| Parar el contenedor de un Engine | El Monitor informa de `ENGINE_DESCONECTADO` y la estación pasa a `FUGA` |
| Parar el contenedor de un Monitor | A los 15 s la estación aparece `DESCONECTADA`; el riego en curso no se interrumpe |
| Parar Central | Los Engine no aceptan riegos nuevos y el FO avisa de que no puede conectar; al volver Central se recupera el estado |
| Bloquear y activar desde el menú de Central o desde el panel | La estación pasa a `FUERA_SERVICIO` y vuelve a `DISPONIBLE` |
| Arrancar un FO con otros segundos (por ejemplo `fo_app ... OP-02 20`) | Sus riegos terminan a los 20 s con causa `NORMAL`, sin recompilar nada |
| Orden desde el panel sin clave o con una clave incorrecta | Central responde `401` y lo anota en la auditoría |
| Latido sin cifrar o con el mensaje cifrado modificado (por ejemplo con `nc`) | Central lo rechaza, la estación no cambia y queda en la auditoría |
| Alerta de clima (`POST /api/alertas/<ws>` en API_Central) con la estación parada | Pasa a `FUERA_SERVICIO`; si regaba, el riego termina con normalidad y después queda `FUERA_SERVICIO` |
| Cancelar la alerta (`DELETE /api/alertas/<ws>`) | Vuelve a `DISPONIBLE`, salvo si tiene una fuga o se bloqueó a mano |

## Ejecución en equipos distintos

Central y Kafka se despliegan en la nube; las estaciones y los FO se lanzan en los equipos del laboratorio. Desde la raíz del repositorio se construyen las imágenes:

```bash
docker build -f Dockerfile.WS_M -t wm_ws_m .
docker build -f Dockerfile.WS_E -t wm_ws_e .
docker build -f Dockerfile.FO -t wm_fo .
```

Cada estación es un par Monitor/Engine en la misma red Docker; el FO conserva su operación pendiente en un volumen:

```bash
docker network create wm_red
docker run -it --name wsm1 --network wm_red wm_ws_m ./WM_WS_M <host_central> <puerto_central> 5000 WS-01 "Parque Principal"
docker run -it --name wse1 --network wm_red -v wse1_data:/app/engine_data wm_ws_e ./WM_WS_E <host_kafka:puerto> wsm1 5000 WS-01
docker run -it --name fo1 -v fo1_data:/app/fo_data wm_fo ./fo_app <host_kafka:puerto> OP-01 300
```

Para lanzar más estaciones en el mismo equipo basta con repetir el par cambiando el nombre de los contenedores, el puerto local y el ID (por ejemplo `wsm2`, `wse2`, `5001` y `WS-02`). Los ID tienen que estar en `config/estaciones.txt` de Central.

En la nube, Central necesita dos accesos: el puerto TCP al que se conectan los Monitor y el puerto HTTP del panel. Kafka tiene que anunciar (`advertised.listeners`) una dirección que sea alcanzable desde los equipos del laboratorio, porque es la que usan Engine y FO para conectarse.

En el servicio de Central de Railway hay que definir las variables `CLAVE_PANEL` (la clave del *Mando de Central*) y `TRUST_PROXY=1`, para que la auditoría guarde la IP real del navegador y no la del proxy de Railway. El panel se abre con el dominio HTTPS que da Railway, así que la clave viaja cifrada.

## Release 2

Módulos nuevos:

- `WM_Registry/` (Node + Express, HTTPS): alta (`POST`), consulta (`GET`), baja (`DELETE`) y token (`POST .../token`). El alta pide la clave `CLAVE_REGISTRY` en `X-API-Key`; consultar y dar de baja, la credencial de la estación o esa clave. Se puede usar desde Postman.
- `API_Central/` (Node + Express): `GET /api/estaciones`, `/api/estaciones/:id`, `/api/operarios`, `/api/riegos`, `/api/alertas`, `/api/clima`, `/api/auditoria`, `/api/central`; WM_W crea y cancela alertas con `POST`/`DELETE /api/alertas/:id` y manda el clima con `PUT /api/clima/:id`, siempre con `CLAVE_WM_W` en `X-API-Key`.
- `WM_W/` (Node, sin librerías): cada 4 s consulta OpenWeather para la ciudad de cada estación (`WM_W/ciudades.txt`, `WS-01#Alicante,ES`). Bajo 0 ºC o con lluvia crea una alerta y, cuando el clima vuelve a ser bueno, la cancela. El fichero se vuelve a leer en cada vuelta y también se cambia desde su menú, sin reiniciar nada. La API key va en `WM_W/openweather_key.txt` (no se sube), en `OPENWEATHER_KEY` o se pone desde el menú.
- `Front/` (Node, sin librerías): página que pide todo a API_Central cada 2 s (estaciones con registro, autenticación, token, clima y alertas, riegos, operarios, errores y auditoría). Se pueden abrir tantas pantallas como se quiera.

Cambios en los módulos de la Release 1:

- Central: autenticación con token y clave por estación (tabla `credenciales`), opción 4 del menú (o `REVOCAR` en el panel) para revocar las claves de una estación, que queda `FUERA_SERVICIO` hasta que su Monitor se autentique de nuevo. Cifra las órdenes de Kafka y descifra lo que manda el Engine. Auditoría de autenticaciones, peticiones del FO con su IP, fugas, reparaciones, desconexiones, bloqueos, alertas, revocaciones y mensajes rechazados.
- Monitor: al arrancar se da de alta si no tiene credencial y se autentica. Menú nuevo: 3 alta, 4 baja, 5 autenticarse en Central, 6 cambiar o restaurar la clave solo en la estación (para probar el error de claves). Variables: `REGISTRY_URL`, `REGISTRY_CA` (certificado del Registry) y `REGISTRY_CLAVE` (clave de alta).
- Engine: recibe la clave del Monitor, descifra las órdenes y cifra lo que publica.
- FO: añade su IP a cada petición.

Variables de la parte cloud (en `.env` para Compose o en Railway): `CLAVE_PANEL`, `CLAVE_WM_W`, `CLAVE_FRONT`, `CLAVE_REGISTRY`, `TOKEN_SEGUNDOS` (opcional) y `REGISTRY_SIN_TLS=1` en Railway (allí el HTTPS lo pone su proxy). El `Dockerfile` de Central arranca con `iniciar_nube.sh` Central, API_Central y WM_Registry en el mismo contenedor (comparten el SQLite); si API_Central o el Registry se caen se relanzan solos y Central sigue regando.

En Compose: API_Central en `http://localhost:3000`, Registry en `https://localhost:8443` (si no hay certificado, se genera al arrancar en `WM_Registry/certs/`) y Front en `http://localhost:8082`. Para el laboratorio:

```bash
docker build -f Dockerfile.WM_W -t wm_w .
docker build -f Dockerfile.Front -t wm_front .
docker run -it -e API_CENTRAL_URL=<url_api_central> -e CLAVE_WM_W=<clave> -e OPENWEATHER_KEY=<key> wm_w
docker run -it --name wsm1 --network wm_red -v wsm1_data:/app/ws_data -v <ruta>/cert.pem:/app/cert.pem \
  -e REGISTRY_URL=https://<host_registry>:8443 -e REGISTRY_CA=/app/cert.pem -e REGISTRY_CLAVE=<clave> \
  wm_ws_m ./WM_WS_M <host_central> <puerto_central> 5000 WS-01 "Parque Principal"
docker run -it -e FO_IP=<ip_del_pc> -v fo1_data:/app/fo_data wm_fo ./fo_app <host_kafka:puerto> OP-01 300
```

Contra el Registry de Railway no hace falta `REGISTRY_CA`, porque su certificado lo firma una CA pública.
