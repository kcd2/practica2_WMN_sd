const sqlite3 = require('sqlite3').verbose();
const path = require('path');
const fs = require('fs');

// Apunta a la misma BD compartida que Central (../db_data/water_management.db); en Docker o Railway se cambia con DB_PATH
const dbPath = process.env.DB_PATH || path.join(__dirname, '..', 'db_data', 'water_management.db');
fs.mkdirSync(path.dirname(dbPath), { recursive: true });

const db = new sqlite3.Database(dbPath);
db.rutaLog = path.join(path.dirname(dbPath), 'auditoria.log'); // la misma copia en fichero que escriben Central y API_Central

db.serialize(() => {
  db.run('PRAGMA journal_mode = WAL;');
  db.run('PRAGMA busy_timeout = 3000;');

  // Tabla de estaciones: el mismo esquema que crea WM_Central.c, por si el Registry arranca antes que Central
  db.run(`
    CREATE TABLE IF NOT EXISTS estaciones (
      id TEXT PRIMARY KEY,
      ubicacion TEXT,
      estado TEXT DEFAULT 'DISPONIBLE',
      caudal REAL DEFAULT 0.0,
      volumen REAL DEFAULT 0.0,
      operario TEXT DEFAULT NULL,
      estado_pre_desconexion TEXT DEFAULT 'DISPONIBLE',
      ultimo_latido INTEGER DEFAULT 0,
      riego_inicio INTEGER DEFAULT NULL,
      riego_fin INTEGER DEFAULT NULL,
      bloqueo_clima INTEGER DEFAULT 0
    );
  `);

  // Tabla nueva de credenciales (#16)
  db.run(`
    CREATE TABLE IF NOT EXISTS credenciales (
      id_ws TEXT PRIMARY KEY,
      ubicacion TEXT NOT NULL,
      token_registro TEXT NOT NULL,
      clave_aes TEXT DEFAULT NULL,
      registrada INTEGER DEFAULT 1,
      fecha_registro INTEGER NOT NULL
    );
  `);

  // Auditoría: el mismo esquema que WM_Central.c y API_Central (#30); los triggers impiden modificar o borrar eventos
  db.run(`
    CREATE TABLE IF NOT EXISTS auditoria (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      fecha_hora TEXT NOT NULL,
      origen TEXT NOT NULL,
      id_origen TEXT,
      ip TEXT,
      accion TEXT NOT NULL,
      recurso TEXT,
      resultado TEXT NOT NULL,
      detalle TEXT
    );
  `);
  db.run(`CREATE TRIGGER IF NOT EXISTS auditoria_sin_cambios BEFORE UPDATE ON auditoria
    BEGIN SELECT RAISE(ABORT, 'la auditoria no se puede modificar'); END;`);
  db.run(`CREATE TRIGGER IF NOT EXISTS auditoria_sin_borrados BEFORE DELETE ON auditoria
    BEGIN SELECT RAISE(ABORT, 'la auditoria no se puede borrar'); END;`);
});

module.exports = db;
