const express = require('express');
const sqlite3 = require('sqlite3');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

// la misma BD que usa Central (en Docker o Railway se cambia con DB_PATH)
const RUTA_BD = process.env.DB_PATH || path.join(__dirname, '..', 'db_data', 'water_management.db');
const RUTA_LOG = path.join(path.dirname(RUTA_BD), 'auditoria.log'); // el mismo fichero de auditoría que escribe Central
const PUERTO = process.env.API_PORT || 3000; // no uso PORT porque en el contenedor ya lo usa el panel de Central

// claves de los clientes en variables de entorno, nunca en el código
// WM_W puede crear y borrar alertas, el Front solo consultar
const CLIENTES = [
  { nombre: 'WM_W', clave: process.env.CLAVE_WM_W, gestiona_alertas: true },
  { nombre: 'FRONT', clave: process.env.CLAVE_FRONT, gestiona_alertas: false },
].filter((cliente) => cliente.clave);

const FORMATO_ID = /^[A-Za-z0-9_-]{1,32}$/; // WS-01, OP-02... (letras, números, - y _)

fs.mkdirSync(path.dirname(RUTA_BD), { recursive: true }); // por si la API arranca antes que Central
const db = new sqlite3.Database(RUTA_BD);
db.configure('busyTimeout', 3000); // espera si Central está escribiendo

// tablas que escribe la API, igual que en WM_Central.c, por si arranca antes que Central
db.serialize(() => {
  db.run(`CREATE TABLE IF NOT EXISTS alertas (
    id_ws TEXT PRIMARY KEY, motivo TEXT NOT NULL, ciudad TEXT NOT NULL,
    temperatura REAL, fecha_hora TEXT NOT NULL)`);
  db.run(`CREATE TABLE IF NOT EXISTS clima (
    id_ws TEXT PRIMARY KEY, ciudad TEXT, temperatura REAL, descripcion TEXT, error TEXT, fecha_hora TEXT NOT NULL)`);
  db.run(`CREATE TABLE IF NOT EXISTS credenciales (
    id_ws TEXT PRIMARY KEY, ubicacion TEXT NOT NULL, token_registro TEXT NOT NULL, clave_aes TEXT DEFAULT NULL,
    registrada INTEGER DEFAULT 1, fecha_registro INTEGER NOT NULL, token TEXT DEFAULT NULL, token_caduca INTEGER DEFAULT NULL)`);
  db.run(`CREATE TABLE IF NOT EXISTS auditoria (
    id INTEGER PRIMARY KEY AUTOINCREMENT, fecha_hora TEXT NOT NULL, origen TEXT NOT NULL,
    id_origen TEXT, ip TEXT, accion TEXT NOT NULL, recurso TEXT, resultado TEXT NOT NULL, detalle TEXT)`);
});

// sqlite3 va con callbacks, con estas dos funciones puedo usar await
function consultar(sql, parametros = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, parametros, (err, filas) => (err ? reject(err) : resolve(filas)));
  });
}

// para INSERT/UPDATE/DELETE, devuelve cuántas filas cambió
function ejecutar(sql, parametros = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, parametros, function (err) {
      if (err) reject(err);
      else resolve(this.changes); // filas afectadas
    });
  });
}

// fecha de ahora en ISO 8601 (UTC), igual que la auditoría de Central
function ahoraISO() {
  return new Date().toISOString().replace(/\.\d{3}Z$/, 'Z');
}

// Central guarda las horas en segundos desde 1970, aquí las paso a ISO 8601
function fecha(segundos) {
  if (!segundos) return null;
  return new Date(segundos * 1000).toISOString().replace(/\.\d{3}Z$/, 'Z');
}

// ip del cliente para la auditoría
function ipCliente(req) {
  return (req.ip || '').replace(/^::ffff:/, ''); // quito el ::ffff: de las ip v4
}

// texto no vacío y de máximo 100 caracteres
function textoValido(texto) {
  return typeof texto === 'string' && texto.trim().length > 0 && texto.length <= 100;
}

// auditoría (#30): misma tabla y mismo fichero que auditar() de Central
function auditar(origen, idOrigen, ip, accion, recurso, resultado, detalle) {
  const evento = { fecha_hora: ahoraISO(), origen, id_origen: idOrigen, ip, accion, recurso, resultado, detalle };
  db.run(
    'INSERT INTO auditoria (fecha_hora, origen, id_origen, ip, accion, recurso, resultado, detalle) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
    [evento.fecha_hora, origen, idOrigen, ip, accion, recurso, resultado, detalle],
    (err) => {
      if (err) console.error('[AUDITORIA] No se pudo guardar el evento:', err.message);
    }
  );
  fs.appendFile(RUTA_LOG, JSON.stringify(evento) + '\n', (err) => {
    if (err) console.error('[AUDITORIA] No se pudo escribir en auditoria.log:', err.message);
  });
}

// compara las claves en tiempo constante para que no se adivinen por lo que tarda
function mismaClave(a, b) {
  const hashA = crypto.createHash('sha256').update(a).digest();
  const hashB = crypto.createHash('sha256').update(b).digest();
  return crypto.timingSafeEqual(hashA, hashB);
}

// autenticación (¿quién eres?) y autorización (¿puedes?) para crear y borrar alertas
function soloWMW(req, res, next) {
  const clave = req.get('X-API-Key') || '';
  const cliente = CLIENTES.find((c) => mismaClave(c.clave, clave));
  const accion = `${req.method} ${req.originalUrl}`;
  if (!cliente) {
    auditar('DESCONOCIDO', '', ipCliente(req), 'AUTENTICACION_FALLIDA', req.params.id, 'ERROR', `${accion} sin clave válida`);
    return res.status(401).json({ error: 'Falta la cabecera X-API-Key o la clave no es válida' });
  }
  if (!cliente.gestiona_alertas) {
    auditar(cliente.nombre, cliente.nombre, ipCliente(req), 'AUTORIZACION_DENEGADA', req.params.id, 'ERROR', `${accion} sin permiso`);
    return res.status(403).json({ error: 'Esta clave no tiene permiso para gestionar alertas' });
  }
  req.cliente = cliente.nombre;
  next();
}

// pasa una fila de la BD al json que devuelve la API
function estacionJSON(fila) {
  let alerta = null;
  if (fila.alerta_motivo) {
    alerta = { motivo: fila.alerta_motivo, ciudad: fila.alerta_ciudad, temperatura: fila.alerta_temperatura };
  }
  // del token solo digo si hay uno pendiente y cuándo caduca, nunca el valor
  let token = 'sin token';
  if (fila.token_caduca && fila.token_caduca * 1000 > Date.now()) token = `pendiente de usar (caduca ${fecha(fila.token_caduca)})`;
  else if (fila.token_caduca) token = 'caducado';
  else if (fila.clave_activa) token = 'usado: autenticada en Central';
  return {
    id: fila.id,
    ubicacion: fila.ubicacion,
    estado: fila.estado,
    caudal: fila.caudal,
    volumen: fila.volumen,
    operario: fila.operario,
    ultimo_latido: fecha(fila.ultimo_latido),
    registrada: Boolean(fila.registrada), // dada de alta en WM_Registry
    fecha_registro: fecha(fila.fecha_registro),
    clave_activa: Boolean(fila.clave_activa), // la clave nunca se devuelve
    claves_revocadas: Boolean(fila.bloqueo_clave),
    token,
    incidencia: fila.incidencia || null, // error de comunicación (p. ej. claves que no coinciden)
    alerta,
  };
}

const SQL_ESTACIONES = `SELECT e.id, e.ubicacion, e.estado, e.caudal, e.volumen, e.operario, e.ultimo_latido,
  e.bloqueo_clave, e.incidencia, c.registrada, c.fecha_registro, c.token_caduca, c.clave_aes IS NOT NULL AS clave_activa,
  a.motivo AS alerta_motivo, a.ciudad AS alerta_ciudad, a.temperatura AS alerta_temperatura
  FROM estaciones e LEFT JOIN alertas a ON a.id_ws = e.id LEFT JOIN credenciales c ON c.id_ws = e.id`;

const app = express();
if (process.env.TRUST_PROXY) app.set('trust proxy', 1); // en Railway, para ver la ip real y no la del proxy
app.use(express.json());

// el Front está en otro dominio, le dejo leer las respuestas
app.use((req, res, next) => {
  res.set('Access-Control-Allow-Origin', '*');
  res.set('Cache-Control', 'no-store'); // el Front siempre quiere el estado de ahora
  next();
});

// todas las rutas con :id comprueban antes el formato del ID
app.param('id', (req, res, next, id) => {
  if (!FORMATO_ID.test(id)) return res.status(400).json({ error: 'Formato de ID no válido' });
  next();
});

// GET /api/estaciones -> todas las estaciones con su estado
app.get('/api/estaciones', async (req, res) => {
  const filas = await consultar(`${SQL_ESTACIONES} ORDER BY e.id`);
  res.json(filas.map(estacionJSON));
});

// GET /api/estaciones/:id -> una estación
app.get('/api/estaciones/:id', async (req, res) => {
  const filas = await consultar(`${SQL_ESTACIONES} WHERE e.id = ?`, [req.params.id]);
  if (filas.length === 0) return res.status(404).json({ error: 'La estación no existe' });
  res.json(estacionJSON(filas[0]));
});

// GET /api/operarios -> operarios dados de alta y su última actividad
app.get('/api/operarios', async (req, res) => {
  const filas = await consultar(`SELECT o.id, o.nombre, o.ultima_peticion, o.ultima_estacion, o.ultimo_resultado,
    (SELECT e.id FROM estaciones e WHERE e.operario = o.id AND e.estado = 'REGANDO' LIMIT 1) AS regando_en
    FROM operarios o ORDER BY o.id`);
  res.json(filas.map((f) => ({
    id: f.id,
    nombre: f.nombre,
    regando_en: f.regando_en,
    ultima_peticion: fecha(f.ultima_peticion),
    ultima_estacion: f.ultima_estacion,
    ultimo_resultado: f.ultimo_resultado,
  })));
});

// GET /api/riegos -> riegos en curso
app.get('/api/riegos', async (req, res) => {
  const filas = await consultar(`SELECT id, operario, riego_inicio, caudal, volumen FROM estaciones
    WHERE estado = 'REGANDO' ORDER BY riego_inicio`);
  const ahora = Math.floor(Date.now() / 1000);
  res.json(filas.map((f) => ({
    estacion: f.id,
    operario: f.operario,
    inicio: fecha(f.riego_inicio),
    segundos: f.riego_inicio ? ahora - f.riego_inicio : null,
    caudal: f.caudal,
    volumen: f.volumen,
  })));
});

// GET /api/alertas -> alertas de clima activas
app.get('/api/alertas', async (req, res) => {
  res.json(await consultar('SELECT id_ws, motivo, ciudad, temperatura, fecha_hora FROM alertas ORDER BY fecha_hora'));
});

// POST /api/alertas/:id -> WM_W crea una alerta de clima para una estación
app.post('/api/alertas/:id', soloWMW, async (req, res) => {
  const { motivo, ciudad, temperatura } = req.body || {};
  if (!textoValido(motivo) || !textoValido(ciudad) || typeof temperatura !== 'number' || !Number.isFinite(temperatura)) {
    return res.status(400).json({ error: 'El cuerpo tiene que ser {"motivo": texto, "ciudad": texto, "temperatura": número}' });
  }
  const estacion = await consultar('SELECT 1 FROM estaciones WHERE id = ?', [req.params.id]);
  if (estacion.length === 0) return res.status(404).json({ error: 'La estación no existe' });

  const alerta = { id_ws: req.params.id, motivo: motivo.trim(), ciudad: ciudad.trim(), temperatura, fecha_hora: ahoraISO() };
  try {
    await ejecutar('INSERT INTO alertas (id_ws, motivo, ciudad, temperatura, fecha_hora) VALUES (?, ?, ?, ?, ?)',
      [alerta.id_ws, alerta.motivo, alerta.ciudad, alerta.temperatura, alerta.fecha_hora]);
  } catch (err) {
    // id_ws es la clave primaria, si ya hay alerta para esa estación el INSERT falla
    if (err.code === 'SQLITE_CONSTRAINT') return res.status(409).json({ error: 'Esa estación ya tiene una alerta activa' });
    throw err;
  }
  auditar(req.cliente, req.cliente, ipCliente(req), 'ALERTA_CLIMA', alerta.id_ws, 'OK',
    `${alerta.motivo} en ${alerta.ciudad} (${alerta.temperatura} ºC)`);
  res.status(201).json(alerta);
});

// DELETE /api/alertas/:id -> WM_W cancela la alerta porque el clima vuelve a ser bueno
app.delete('/api/alertas/:id', soloWMW, async (req, res) => {
  const borradas = await ejecutar('DELETE FROM alertas WHERE id_ws = ?', [req.params.id]);
  if (borradas === 0) return res.status(404).json({ error: 'Esa estación no tiene ninguna alerta activa' });
  auditar(req.cliente, req.cliente, ipCliente(req), 'ALERTA_CANCELADA', req.params.id, 'OK', 'Alerta de clima cancelada');
  res.json({ mensaje: 'Alerta cancelada', id_ws: req.params.id });
});

// GET /api/clima -> último clima de cada estación que mandó WM_W (o el error si no pudo consultarlo)
app.get('/api/clima', async (req, res) => {
  res.json(await consultar('SELECT id_ws, ciudad, temperatura, descripcion, error, fecha_hora FROM clima ORDER BY id_ws'));
});

// PUT /api/clima/:id -> WM_W actualiza el clima de una estación cada 4 s (modificar = PUT)
// cuerpo {ciudad, temperatura, descripcion} o {ciudad, error} si OpenWeather no responde
app.put('/api/clima/:id', soloWMW, async (req, res) => {
  const { ciudad, temperatura, descripcion, error } = req.body || {};
  const conError = textoValido(error);
  if (!textoValido(ciudad) || (!conError && (typeof temperatura !== 'number' || !Number.isFinite(temperatura)))) {
    return res.status(400).json({ error: 'El cuerpo tiene que ser {"ciudad", "temperatura", "descripcion"} o {"ciudad", "error"}' });
  }
  const estacion = await consultar('SELECT 1 FROM estaciones WHERE id = ?', [req.params.id]);
  if (estacion.length === 0) return res.status(404).json({ error: 'La estación no existe' });
  const clima = {
    id_ws: req.params.id,
    ciudad: ciudad.trim(),
    temperatura: conError ? null : temperatura,
    descripcion: conError || !textoValido(descripcion) ? null : descripcion.trim(),
    error: conError ? error.trim() : null,
    fecha_hora: ahoraISO(),
  };
  await ejecutar(`INSERT OR REPLACE INTO clima (id_ws, ciudad, temperatura, descripcion, error, fecha_hora)
    VALUES (?, ?, ?, ?, ?, ?)`, [clima.id_ws, clima.ciudad, clima.temperatura, clima.descripcion, clima.error, clima.fecha_hora]);
  res.json(clima);
});

// GET /api/auditoria?limite=50&resultado=ERROR -> últimos eventos (el más nuevo primero)
app.get('/api/auditoria', async (req, res) => {
  const limite = req.query.limite === undefined ? 50 : Number(req.query.limite);
  const resultado = req.query.resultado;
  if (!Number.isInteger(limite) || limite < 1 || limite > 500) {
    return res.status(400).json({ error: 'limite tiene que ser un número entre 1 y 500' });
  }
  if (resultado !== undefined && resultado !== 'OK' && resultado !== 'ERROR') {
    return res.status(400).json({ error: 'resultado tiene que ser OK o ERROR' });
  }
  const filas = await consultar(`SELECT fecha_hora, origen, id_origen, ip, accion, recurso, resultado, detalle
    FROM auditoria WHERE (? IS NULL OR resultado = ?) ORDER BY id DESC LIMIT ?`,
  [resultado ?? null, resultado ?? null, limite]);
  res.json(filas);
});

// GET /api/central -> último evento que apuntó Central (mensaje de estado para el Front)
app.get('/api/central', (req, res) => {
  fs.readFile(path.join(path.dirname(RUTA_BD), 'ultima_peticion.txt'), 'utf8', (err, texto) => {
    res.json({ ultimo_evento: err ? null : texto.trim() });
  });
});

// cualquier otra ruta da 404
app.use((req, res) => {
  res.status(404).json({ error: 'Ruta no encontrada' });
});

// errores: json mal formado (400) o fallo de la BD (500), respondo en vez de tumbar el servidor
app.use((err, req, res, next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ error: 'El cuerpo no es un JSON válido' });
  console.error('[API_Central] Error:', err.message);
  auditar('CENTRAL', 'API_Central', ipCliente(req), 'ERROR', req.originalUrl, 'ERROR', err.message);
  res.status(500).json({ error: 'Error en la base de datos' });
});

app.listen(PUERTO, (err) => {
  if (err) {
    console.error(`[API_Central] No se pudo abrir el puerto ${PUERTO}:`, err.message);
    process.exit(1);
  }
  console.log(`[API_Central] Escuchando en el puerto ${PUERTO} (BD: ${RUTA_BD})`);
  if (!process.env.CLAVE_WM_W) console.log('[API_Central] Aviso: falta CLAVE_WM_W, nadie podrá crear ni borrar alertas');
});
