const fs = require('fs');
const path = require('path');
const readline = require('readline');

// Uso: node weather.js <URL_API_CENTRAL> <API_KEY_OPENWEATHER> <CLAVE_WM_W>
const API_CENTRAL = process.argv[2] || process.env.API_CENTRAL || 'http://localhost:3000';
const OPENWEATHER_KEY = process.argv[3] || process.env.OPENWEATHER_KEY || '';
const CLAVE_WM_W = process.argv[4] || process.env.CLAVE_WM_W || 'clave_wmw_123';

if (!OPENWEATHER_KEY) {
  console.error('Uso: node weather.js <URL_API_CENTRAL> <API_KEY_OPENWEATHER> [CLAVE_WM_W]');
  process.exit(1);
}

const rutaCiudades = path.join(__dirname, 'ciudades.json');
let estacionesCiudades = JSON.parse(fs.readFileSync(rutaCiudades, 'utf8'));
const estadoAlertas = {};

function guardarCiudades() {
  fs.writeFileSync(rutaCiudades, JSON.stringify(estacionesCiudades, null, 2));
}

async function comprobarClima() {
  for (const [idWs, ciudad] of Object.entries(estacionesCiudades)) {
    try {
      const url = `http://api.openweathermap.org/data/2.5/weather?q=${encodeURIComponent(ciudad)}&appid=${OPENWEATHER_KEY}&units=metric`;
      const resp = await fetch(url);
      if (!resp.ok) {
        console.log(`[CLIMA ${idWs}] Error al consultar "${ciudad}" (HTTP ${resp.status})`);
        continue;
      }

      const data = await resp.json();
      const temp = Number(data.main.temp);
      const condicion = data.weather && data.weather[0] ? data.weather[0].main : 'Clear';
      const hayRiesgo = temp < 0 || ['Rain', 'Drizzle', 'Thunderstorm', 'Snow'].includes(condicion);

      console.log(`[CLIMA ${idWs} - ${ciudad}] ${temp}°C | ${condicion} -> ${hayRiesgo ? 'ALERTA' : 'OK'}`);

      if (hayRiesgo && !estadoAlertas[idWs]) {
        const motivo = temp < 0 ? `Helada (${temp}°C)` : `Lluvia/Nieve (${condicion})`;
        await enviarAlertaCentral(idWs, ciudad, temp, motivo);
        estadoAlertas[idWs] = true;
      } else if (!hayRiesgo && estadoAlertas[idWs]) {
        await cancelarAlertaCentral(idWs);
        estadoAlertas[idWs] = false;
      }
    } catch (err) {
      console.log(`[CLIMA ${idWs}] Fallo de red: ${err.message}`);
    }
  }
}

async function enviarAlertaCentral(idWs, ciudad, temperatura, motivo) {
  try {
    const resp = await fetch(`${API_CENTRAL}/api/alertas/${idWs}`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-API-Key': CLAVE_WM_W
      },
      body: JSON.stringify({ motivo, ciudad, temperatura })
    });
    console.log(`[API_Central] POST alerta ${idWs} (${motivo}) -> HTTP ${resp.status}`);
  } catch (err) {
    console.log(`[API_Central] No se pudo enviar alerta ${idWs}: ${err.message}`);
  }
}

async function cancelarAlertaCentral(idWs) {
  try {
    const resp = await fetch(`${API_CENTRAL}/api/alertas/${idWs}`, {
      method: 'DELETE',
      headers: { 'X-API-Key': CLAVE_WM_W }
    });
    console.log(`[API_Central] DELETE alerta ${idWs} -> HTTP ${resp.status}`);
  } catch (err) {
    console.log(`[API_Central] No se pudo cancelar alerta ${idWs}: ${err.message}`);
  }
}

const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

function mostrarMenu() {
  console.log('\n--- WEATHER CONTROL OFFICE (WM_W) ---');
  console.log('1. Ver estaciones y ciudades actuales');
  console.log('2. Cambiar ciudad de una estación (en caliente)');
  rl.question('Opción: ', (op) => {
    if (op.trim() === '1') {
      console.table(estacionesCiudades);
      mostrarMenu();
    } else if (op.trim() === '2') {
      rl.question('ID de estación (ej. WS-01): ', (id) => {
        const idLimpio = id.trim().toUpperCase();
        rl.question('Nueva ciudad (ej. Yakutsk, London, Alicante): ', (nuevaCiudad) => {
          if (nuevaCiudad.trim()) {
            estacionesCiudades[idLimpio] = nuevaCiudad.trim();
            guardarCiudades();
            console.log(`>> ${idLimpio} actualizada a ${nuevaCiudad.trim()}`);
          }
          mostrarMenu();
        });
      });
    } else {
      mostrarMenu();
    }
  });
}

console.log(`[WM_W] Consultando OpenWeather cada 4s -> Central: ${API_CENTRAL}`);
comprobarClima();
setInterval(comprobarClima, 4000);
mostrarMenu();