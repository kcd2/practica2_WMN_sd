const express = require('express');
const Database = require('better-sqlite3');

// misma base de datos que usa Central
const db = new Database(process.env.DB_PATH || '../db_data/water_management.db');
db.pragma('busy_timeout = 3000'); // espera si Central está escribiendo

const app = express();
app.use(express.json());

app.get('/api/estaciones/:id', (req, res) => {
  try {
    // con ? el id nunca se mete directamente en el SQL (evita inyección)
    const fila = db.prepare('SELECT * FROM estaciones WHERE id = ?').get(req.params.id);
    if (!fila) return res.status(404).json({ error: 'La estación no existe' });
    res.json(fila);
  } catch (e) {
    // respondemos 500 en vez de hacer throw, que tumbaría el servidor
    res.status(500).json({ error: 'Error en la base de datos' });
  }
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`API_Central en el puerto ${PORT}`));
