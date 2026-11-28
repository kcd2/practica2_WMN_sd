const express = require('express');
const sqlite3 = require('sqlite3');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

// misma base de datos que usa Central (en Docker o Railway se puede cambiar con DB_PATH)
const RUTA_BD = process.env.DB_PATH || path.join(__dirname, '..', 'db_data', 'water_management.db');
const RUTA_LOG = path.join(path.dirname(RUTA_BD), 'auditoria.log'); // la misma copia en fichero que escribe Central
const PUERTO = process.env.API_PORT || 3000; // no usamos PORT porque en el contenedor ya lo usa el panel de Central

// claves de los clientes de la API: van en variables de entorno, nunca en el código
// WM_W puede crear y borrar alertas; el Front solo puede consultar
const CLIENTES = [
  { nombre: 'WM_W', clave: process.env.CLAVE_WM_W, gestiona_alertas: true },
  { nombre: 'FRONT', clave: process.env.CLAVE_FRONT, gestiona_alertas: false },
].filter((cliente) => cliente.clave);

const FORMATO_ID = /^[A-Za-z0-9_-]{1,32}$/; // WS-01, OP-02... (letras, números, guion y guion bajo)

fs.mkdirSync(path.dirname(RUTA_BD), { recursive: true }); // por si la API arranca antes que Central
const db = new sqlite3.Database(RUTA_BD);
db.configure('busyTimeout', 3000); // espera si Central está escribiendo

// tablas que escribe esta API, con el mismo esquema que WM_Central.c, por si arranca antes que Central
db.serialize(() => {
  db.run(`CREATE TABLE IF NOT EXISTS alertas (
    id_ws TEXT PRIMARY KEY, motivo TEXT NOT NULL, ciudad TEXT NOT NULL,
    temperatura REAL, fecha_hora TEXT NOT NULL)`);
  db.run(`CREATE TABLE IF NOT EXISTS auditoria (
    id INTEGER PRIMARY KEY AUTOINCREMENT, fecha_hora TEXT NOT NULL, origen TEXT NOT NULL,
    id_origen TEXT, ip TEXT, accion TEXT NOT NULL, recurso TEXT, resultado TEXT NOT NULL, detalle TEXT)`);
});

// sqlite3 trabaja con callbacks; con estas dos funciones podemos usar await
function consultar(sql, parametros = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, parametros, (err, filas) => (err ? reject(err) : resolve(filas)));
  });
}

function ejecutar(sql, parametros = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, parametros, function (err) {
      if (err) reject(err);
      else resolve(this.changes); // número de filas afectadas
    });
  });
}

// fecha actual en ISO 8601 (UTC, sin milisegundos), igual que la auditoría de Central
function ahoraISO() {
  return new Date().toISOString().replace(/\.\d{3}Z$/, 'Z');
}

// Central guarda las horas en segundos desde 1970: las devolvemos en ISO 8601
function fecha(segundos) {
  if (!segundos) return null;
  return new Date(segundos * 1000).toISOString().replace(/\.\d{3}Z$/, 'Z');
}

function ipCliente(req) {
  return (req.ip || '').replace(/^::ffff:/, ''); // quita el prefijo IPv6 de las direcciones IPv4
}

function textoValido(texto) {
  return typeof texto === 'string' && texto.trim().length > 0 && texto.length <= 100;
}

// auditoría (#30): misma tabla y mismo formato de fichero que la función auditar() de Central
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

// compara las claves en tiempo constante, para que no se puedan adivinar midiendo lo que tarda la respuesta
function mismaClave(a, b) {
  const hashA = crypto.createHash('sha256').update(a).digest();
  const hashB = crypto.createHash('sha256').update(b).digest();
  return crypto.timingSafeEqual(hashA, hashB);
}

// autenticación (¿quién eres?) y autorización (¿puedes hacerlo?) para crear y borrar alertas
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

function estacionJSON(fila) {
  let alerta = null;
  if (fila.alerta_motivo) {
    alerta = { motivo: fila.alerta_motivo, ciudad: fila.alerta_ciudad, temperatura: fila.alerta_temperatura };
  }
  return {
    id: fila.id,
    ubicacion: fila.ubicacion,
    estado: fila.estado,
    caudal: fila.caudal,
    volumen: fila.volumen,
    operario: fila.operario,
    ultimo_latido: fecha(fila.ultimo_latido),
    registrada: null, // pendiente de la tabla del Registry (#22)
    clave_activa: null, // pendiente de las claves de Central (#21); la clave en sí nunca se devuelve
    alerta,
  };
}

const SQL_ESTACIONES = `SELECT e.id, e.ubicacion, e.estado, e.caudal, e.volumen, e.operario, e.ultimo_latido,
  a.motivo AS alerta_motivo, a.ciudad AS alerta_ciudad, a.temperatura AS alerta_temperatura
  FROM estaciones e LEFT JOIN alertas a ON a.id_ws = e.id`;

const app = express();
if (process.env.TRUST_PROXY) app.set('trust proxy', 1); // en Railway, para ver la IP real del cliente y no la del proxy
app.use(express.json());

// el Front se abre en el navegador desde otro dominio: le dejamos leer las respuestas
app.use((req, res, next) => {
  res.set('Access-Control-Allow-Origin', '*');
  next();
});

// cualquier ruta con :id comprueba primero que el ID tiene un formato válido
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
    // la clave primaria es id_ws: si ya hay una alerta para esa estación, el INSERT falla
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

// GET /api/auditoria?limite=50&resultado=ERROR -> últimos eventos (el más reciente primero)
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

app.use((req, res) => {
  res.status(404).json({ error: 'Ruta no encontrada' });
});

// errores: JSON mal formado (400) o fallo de la base de datos (500). Respondemos en vez de tumbar el servidor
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
