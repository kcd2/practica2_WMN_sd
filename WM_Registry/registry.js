const https = require('https');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const express = require('express');
const db = require('./db');

const app = express();
if (process.env.TRUST_PROXY) app.set('trust proxy', 1); // en Railway, para ver la ip real de la estación y no la del proxy
app.use(express.json());

// no uso PORT porque en el contenedor de Central ya lo usa el panel
const PORT = process.env.REGISTRY_PORT || 8443;
const FORMATO_ID = /^[A-Za-z0-9_-]{1,32}$/; // WS-01, WS-02... (el mismo formato que en API_Central)

// ip de la estación para la auditoría
function ipCliente(req) {
  return (req.ip || 'N/A').replace(/^::ffff:/, ''); // quito el ::ffff: de las ip v4
}

// auditoría (#30): misma tabla y mismo fichero que Central y API_Central
function registrarAuditoria(idOrigen, ip, accion, resultado, descripcion) {
  const evento = {
    fecha_hora: new Date().toISOString().replace(/\.\d{3}Z$/, 'Z'),
    origen: 'REGISTRY',
    id_origen: idOrigen,
    ip: ip || 'N/A',
    accion,
    recurso: idOrigen,
    resultado,
    detalle: descripcion,
  };
  db.run(
    'INSERT INTO auditoria (fecha_hora, origen, id_origen, ip, accion, recurso, resultado, detalle) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
    [evento.fecha_hora, evento.origen, evento.id_origen, evento.ip, accion, evento.recurso, resultado, descripcion],
    (err) => {
      if (err) console.error('[WM_Registry] No se pudo guardar la auditoría:', err.message);
    }
  );
  fs.appendFile(db.rutaLog, JSON.stringify(evento) + '\n', (err) => {
    if (err) console.error('[WM_Registry] No se pudo escribir en auditoria.log:', err.message);
  });
}

// todas las rutas con :id comprueban antes el formato del ID
app.param('id', (req, res, next, id) => {
  if (!FORMATO_ID.test(id)) return res.status(400).json({ error: 'Formato de ID no válido' });
  next();
});

// la credencial no se guarda en claro, solo su hash
function hashCredencial(credencial) {
  return crypto.createHash('sha256').update(credencial).digest('hex');
}

// compara en tiempo constante para que no se adivine por lo que tarda
function mismaClave(a, b) {
  const hashA = crypto.createHash('sha256').update(a).digest();
  const hashB = crypto.createHash('sha256').update(b).digest();
  return crypto.timingSafeEqual(hashA, hashB);
}

// clave de alta (X-API-Key) que tienen las estaciones y quien administra (Postman...)
function esAdministrador(req) {
  const clave = process.env.CLAVE_REGISTRY;
  return Boolean(clave) && mismaClave(req.get('X-API-Key') || '', clave);
}

// credencial que manda la estación en Authorization: Bearer <credencial>
function credencialDe(req) {
  const cabecera = req.get('Authorization') || '';
  return cabecera.startsWith('Bearer ') ? cabecera.slice(7).trim() : '';
}

// el alta solo la puede pedir quien tenga la clave de alta
function soloConClaveAlta(req, res, next) {
  if (!esAdministrador(req)) {
    registrarAuditoria(req.params.id, ipCliente(req), 'AUTENTICACION_FALLIDA', 'ERROR', `${req.method} ${req.originalUrl} sin clave de alta válida`);
    return res.status(401).json({ error: 'Falta la cabecera X-API-Key o la clave no es válida' });
  }
  next();
}

// consultar o dar de baja: la propia estación con su credencial o quien tenga la clave de alta
function soloEstacionOAdministrador(req, res, next) {
  if (esAdministrador(req)) return next();
  const credencial = credencialDe(req);
  db.get('SELECT token_registro FROM credenciales WHERE id_ws = ? AND registrada = 1', [req.params.id], (err, row) => {
    if (err) return next(err);
    if (!credencial || !row || !mismaClave(hashCredencial(credencial), row.token_registro)) {
      registrarAuditoria(req.params.id, ipCliente(req), 'AUTENTICACION_FALLIDA', 'ERROR', `${req.method} ${req.originalUrl} sin credencial válida`);
      return res.status(401).json({ error: 'Hace falta la credencial de la estación (Authorization: Bearer) o la clave de alta' });
    }
    next();
  });
}

// 1. POST /registry/estaciones/:id -> Alta de estación y generación de credencial (crear = POST)
app.post('/registry/estaciones/:id', soloConClaveAlta, (req, res) => {
  const id = req.params.id;
  const ubicacion = req.body && typeof req.body.ubicacion === 'string' ? req.body.ubicacion.trim() : '';
  const ip = ipCliente(req);

  if (!ubicacion || ubicacion.length > 100) {
    return res.status(400).json({ error: 'Falta el campo ubicacion en el cuerpo JSON' });
  }

  db.get('SELECT * FROM credenciales WHERE id_ws = ? AND registrada = 1', [id], (err, row) => {
    if (err) return res.status(500).json({ error: 'Error interno de base de datos' });
    if (row) {
      registrarAuditoria(id, ip, 'ALTA_REGISTRY', 'ERROR', `Intento de alta repetido para ${id}`);
      return res.status(409).json({ error: 'La estación ya está registrada' });
    }

    const credencial = crypto.randomBytes(16).toString('hex');
    const ahora = Math.floor(Date.now() / 1000);

    db.run(
      `INSERT OR REPLACE INTO credenciales (id_ws, ubicacion, token_registro, clave_aes, registrada, fecha_registro)
       VALUES (?, ?, ?, NULL, 1, ?)`,
      [id, ubicacion, hashCredencial(credencial), ahora], // guardo el hash, la credencial solo la tiene la estación
      (errInsert) => {
        if (errInsert) return res.status(500).json({ error: 'No se pudo guardar la credencial' });

        db.run(
          `INSERT OR IGNORE INTO estaciones (id, ubicacion, estado, caudal, volumen, estado_pre_desconexion, ultimo_latido)
           VALUES (?, ?, 'DESCONECTADA', 0.0, 0.0, 'DISPONIBLE', 0)`,
          [id, ubicacion],
          (errEstacion) => {
            if (errEstacion) console.error('[WM_Registry] No se pudo añadir la estación:', errEstacion.message);
          }
        );

        registrarAuditoria(id, ip, 'ALTA_REGISTRY', 'OK', `Estación ${id} dada de alta en ${ubicacion}`);
        return res.status(201).json({
          id: id,
          ubicacion: ubicacion,
          credencial: credencial
        });
      }
    );
  });
});

// 2. GET /registry/estaciones/:id -> Consultar si está registrada
app.get('/registry/estaciones/:id', soloEstacionOAdministrador, (req, res) => {
  const id = req.params.id;
  db.get('SELECT id_ws, ubicacion, registrada FROM credenciales WHERE id_ws = ? AND registrada = 1', [id], (err, row) => {
    if (err) return res.status(500).json({ error: 'Error interno de base de datos' });
    if (!row) return res.status(404).json({ error: 'Estación no registrada' });

    return res.status(200).json({
      id: row.id_ws,
      ubicacion: row.ubicacion,
      registrada: true
    });
  });
});

// 3. DELETE /registry/estaciones/:id -> Baja de estación (también borra su clave, así Central ya no la acepta)
app.delete('/registry/estaciones/:id', soloEstacionOAdministrador, (req, res) => {
  const id = req.params.id;
  const ip = ipCliente(req);

  db.get('SELECT * FROM credenciales WHERE id_ws = ? AND registrada = 1', [id], (err, row) => {
    if (err) return res.status(500).json({ error: 'Error interno de base de datos' });
    if (!row) {
      registrarAuditoria(id, ip, 'BAJA_REGISTRY', 'ERROR', `Baja de ${id}, que no estaba registrada`);
      return res.status(404).json({ error: 'Estación no existe o ya estaba dada de baja' });
    }

    db.run('DELETE FROM credenciales WHERE id_ws = ?', [id], (errDel) => {
      if (errDel) return res.status(500).json({ error: 'Error al eliminar credencial' });

      registrarAuditoria(id, ip, 'BAJA_REGISTRY', 'OK', `Estación ${id} dada de baja en WM_Registry`);
      return res.status(200).json({ mensaje: `Baja hecha para ${id}` });
    });
  });
});

// 4. POST /registry/estaciones/:id/token -> token caducable para autenticarse en Central
// la estación manda su credencial; si no está registrada se le deniega
app.post('/registry/estaciones/:id/token', (req, res, next) => {
  const id = req.params.id;
  const ip = ipCliente(req);
  const credencial = credencialDe(req);
  db.get('SELECT token_registro FROM credenciales WHERE id_ws = ? AND registrada = 1', [id], (err, row) => {
    if (err) return next(err);
    if (!row) {
      registrarAuditoria(id, ip, 'AUTENTICACION_FALLIDA', 'ERROR', `${id} no está registrada: autenticación denegada`);
      return res.status(403).json({ error: 'Estación no registrada: autenticación denegada' });
    }
    if (!credencial || !mismaClave(hashCredencial(credencial), row.token_registro)) {
      registrarAuditoria(id, ip, 'AUTENTICACION_FALLIDA', 'ERROR', `Credencial no válida para ${id}`);
      return res.status(401).json({ error: 'Credencial no válida' });
    }
    const segundos = Number(process.env.TOKEN_SEGUNDOS) || 120; // el token caduca a los 2 min y solo vale una vez
    const token = crypto.randomBytes(24).toString('hex');
    const caduca = Math.floor(Date.now() / 1000) + segundos;
    db.run('UPDATE credenciales SET token = ?, token_caduca = ? WHERE id_ws = ?', [token, caduca, id], (errToken) => {
      if (errToken) return next(errToken);
      registrarAuditoria(id, ip, 'AUTENTICACION_OK', 'OK', `Token para Central emitido (caduca en ${segundos} s)`);
      res.status(201).json({ id, token, caduca: new Date(caduca * 1000).toISOString() });
    });
  });
});

// cualquier otra ruta da 404 en json
app.use((req, res) => res.status(404).json({ error: 'Ruta no encontrada' }));
// errores (json mal formado o fallos) también en json
app.use((err, req, res, next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ error: 'El cuerpo no es un JSON válido' });
  console.error('[WM_Registry] Error:', err.message);
  res.status(500).json({ error: 'Error interno' });
});

// en local va por https con certs/, en Railway el https lo pone su proxy
// y allí se arranca con REGISTRY_SIN_TLS=1 (http dentro del contenedor)
const rutaKey = path.join(__dirname, 'certs', 'key.pem');
const rutaCert = path.join(__dirname, 'certs', 'cert.pem');

if (process.env.REGISTRY_SIN_TLS === '1') {
  http.createServer(app).listen(PORT, '0.0.0.0', () => {
    console.log(`[WM_Registry] Servidor HTTP (el HTTPS lo pone el proxy) escuchando en el puerto ${PORT}`);
  });
} else {
  if (!fs.existsSync(rutaKey) || !fs.existsSync(rutaCert)) {
    console.error('[WM_Registry] Faltan certs/key.pem y certs/cert.pem: genéralos con ./generar_certs.sh');
    process.exit(1);
  }
  const opcionesHttps = {
    key: fs.readFileSync(rutaKey),
    cert: fs.readFileSync(rutaCert)
  };
  https.createServer(opcionesHttps, app).listen(PORT, '0.0.0.0', () => {
    console.log(`[WM_Registry] Servidor HTTPS escuchando en https://0.0.0.0:${PORT}`);
  });
}
if (!process.env.CLAVE_REGISTRY) console.log('[WM_Registry] Aviso: falta CLAVE_REGISTRY, nadie podrá dar altas');
