// WM_W: cada 4 s miro el clima de la ciudad de cada estación en OpenWeather
// si hiela (menos de 0 ºC) o llueve aviso a Central con una alerta por API_Central, y la cancelo cuando mejora
// no uso librerías: fetch y readline ya vienen con Node
const fs = require('fs');
const path = require('path');
const readline = require('readline');

// todo se configura fuera del código: variables de entorno y ficheros
const API_CENTRAL = (process.env.API_CENTRAL_URL || 'http://localhost:3000').replace(/\/$/, '');
const CLAVE_WM_W = process.env.CLAVE_WM_W || '';
const OPENWEATHER_URL = process.env.OPENWEATHER_URL || 'https://api.openweathermap.org/data/2.5/weather';
const RUTA_CIUDADES = process.env.CIUDADES_FILE || path.join(__dirname, 'ciudades.txt');
const RUTA_KEY = process.env.OPENWEATHER_KEY_FILE || path.join(__dirname, 'openweather_key.txt');
const INTERVALO_MS = 4000; // cada 4 s, como pide el enunciado

const SIN_OPENWEATHER = 'Imposible acceder al clima. Conexión con OpenWeather no disponible.';

let ultimoClima = {}; // id_ws -> último clima que he visto (para el menú)
let errorClimaAnterior = '';
let errorApiAnterior = '';

// lee ciudades.txt (WS-01#Alicante,ES); lo leo en cada vuelta, así se puede cambiar sin reiniciar nada
function leerCiudades() {
  const ciudades = {};
  let texto = '';
  try {
    texto = fs.readFileSync(RUTA_CIUDADES, 'utf8');
  } catch {
    return ciudades;
  }
  for (const linea of texto.split(/\r?\n/)) {
    const [id, ciudad] = linea.split('#').map((trozo) => (trozo || '').trim());
    if (id && ciudad) ciudades[id] = ciudad;
  }
  return ciudades;
}

// guarda las ciudades en el fichero (lo usa el menú)
function guardarCiudades(ciudades) {
  const texto = Object.entries(ciudades).map(([id, ciudad]) => `${id}#${ciudad}`).join('\n');
  fs.writeFileSync(RUTA_CIUDADES, texto + '\n');
}

// api key de OpenWeather: la del fichero (la cambia el menú) o la de la variable OPENWEATHER_KEY
function leerApiKey() {
  try {
    const key = fs.readFileSync(RUTA_KEY, 'utf8').trim();
    if (key) return key;
  } catch {
    // sin fichero miro la variable
  }
  return (process.env.OPENWEATHER_KEY || '').trim();
}

// enseña un aviso solo cuando cambia, para no llenar la pantalla cada 4 s
function avisarClima(error) {
  if (error !== errorClimaAnterior) {
    console.log(error ? `[WM_W] ${error}` : '[WM_W] Conexión con OpenWeather restablecida.');
    errorClimaAnterior = error;
  }
}

function avisarApi(error) {
  if (error !== errorApiAnterior) {
    console.log(error ? `[WM_W] ${error}` : '[WM_W] Conexión con API_Central restablecida.');
    errorApiAnterior = error;
  }
}

// pide el clima de una ciudad a OpenWeather, en ºC con units=metric
async function consultarClima(ciudad, key) {
  const url = `${OPENWEATHER_URL}?q=${encodeURIComponent(ciudad)}&appid=${encodeURIComponent(key)}&units=metric&lang=es`;
  const res = await fetch(url, { signal: AbortSignal.timeout(3000) });
  const datos = await res.json().catch(() => ({}));
  if (res.status === 401) throw new Error('OpenWeather no acepta la API key (revisa el fichero o la opción 3 del menú).');
  if (res.status === 404) throw new Error(`OpenWeather no conoce la ciudad ${ciudad}.`);
  if (!res.ok || !datos.main) throw new Error(`OpenWeather respondió ${res.status}.`);
  const tiempo = (datos.weather && datos.weather[0]) || {};
  const llueve = ['Rain', 'Drizzle', 'Thunderstorm'].includes(tiempo.main) || Boolean(datos.rain);
  return { temperatura: datos.main.temp, descripcion: tiempo.description || tiempo.main || '', llueve };
}

// petición a API_Central con la clave de WM_W (X-API-Key)
async function api(metodo, ruta, cuerpo) {
  const opciones = { method: metodo, headers: { 'X-API-Key': CLAVE_WM_W }, signal: AbortSignal.timeout(3000) };
  if (cuerpo) {
    opciones.headers['Content-Type'] = 'application/json';
    opciones.body = JSON.stringify(cuerpo);
  }
  const res = await fetch(API_CENTRAL + ruta, opciones);
  if (res.status === 401 || res.status === 403) throw new Error('API_Central no acepta la clave de WM_W (CLAVE_WM_W).');
  return { status: res.status, datos: await res.json().catch(() => ({})) };
}

// una vuelta: clima de cada ciudad, se lo mando a la API y creo o cancelo alertas
async function vuelta() {
  const ciudades = leerCiudades();
  const key = leerApiKey();

  // una consulta por ciudad distinta (el plan gratis deja 60 por minuto)
  const porCiudad = {};
  let errorGeneral = '';
  for (const ciudad of new Set(Object.values(ciudades))) {
    if (!key) {
      porCiudad[ciudad] = { error: 'Falta la API key de OpenWeather (fichero openweather_key.txt u opción 3 del menú).' };
    } else {
      try {
        porCiudad[ciudad] = await consultarClima(ciudad, key);
      } catch (err) {
        // si fetch no llega ni a conectar es que no hay conexión con OpenWeather
        const sinConexion = err.name === 'TypeError' || err.name === 'TimeoutError';
        porCiudad[ciudad] = { error: sinConexion ? SIN_OPENWEATHER : err.message };
      }
    }
    if (porCiudad[ciudad].error && !errorGeneral) errorGeneral = porCiudad[ciudad].error;
  }
  avisarClima(errorGeneral);

  try {
    // las alertas que tiene Central ahora, así si WM_W se reinicia sigue donde lo dejó
    const { datos } = await api('GET', '/api/alertas');
    const conAlerta = new Set(Array.isArray(datos) ? datos.map((alerta) => alerta.id_ws) : []);
    for (const [id, ciudad] of Object.entries(ciudades)) {
      const clima = porCiudad[ciudad];
      ultimoClima[id] = { ciudad, ...clima };
      if (clima.error) {
        await api('PUT', `/api/clima/${encodeURIComponent(id)}`, { ciudad, error: clima.error });
        continue; // sin clima no toco las alertas
      }
      await api('PUT', `/api/clima/${encodeURIComponent(id)}`, { ciudad, temperatura: clima.temperatura, descripcion: clima.descripcion });
      let motivo = null;
      if (clima.temperatura < 0) motivo = 'Helada';
      else if (clima.llueve) motivo = 'Lluvia';
      if (motivo && !conAlerta.has(id)) {
        const r = await api('POST', `/api/alertas/${encodeURIComponent(id)}`, { motivo, ciudad, temperatura: clima.temperatura });
        if (r.status === 201) console.log(`[WM_W] ALERTA ${motivo} en ${id} (${ciudad}, ${clima.temperatura} ºC): aviso a Central para que la pare.`);
        else if (r.status === 404) console.log(`[WM_W] ${id} no existe en Central.`);
      } else if (!motivo && conAlerta.has(id)) {
        const r = await api('DELETE', `/api/alertas/${encodeURIComponent(id)}`);
        if (r.status === 200) console.log(`[WM_W] Clima favorable en ${id} (${ciudad}, ${clima.temperatura} ºC): alerta cancelada.`);
      }
    }
    avisarApi('');
  } catch (err) {
    const sinConexion = err.name === 'TypeError' || err.name === 'TimeoutError';
    avisarApi(sinConexion ? `Imposible conectar con API_Central (${API_CENTRAL}): las alertas no llegan a Central.` : err.message);
  }
}

// repite la vuelta cada 4 s contando lo que tardó
async function bucle() {
  const inicio = Date.now();
  try {
    await vuelta();
  } catch (err) {
    console.error('[WM_W] Error inesperado:', err.message);
  }
  setTimeout(bucle, Math.max(0, INTERVALO_MS - (Date.now() - inicio)));
}

// menú para cambiar ciudades y api key sin reiniciar
function menu() {
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
  rl.on('close', () => console.log('[WM_W] Sin teclado: el menú queda desactivado (se puede editar ciudades.txt).'));
  const preguntar = (texto) => new Promise((resolve) => rl.question(texto, resolve));

  const mostrar = async () => {
    console.log('\n--- MENU WM_W ---');
    console.log('1. Ver ciudades y último clima');
    console.log('2. Cambiar la ciudad de una estación');
    console.log('3. Cambiar la API key de OpenWeather');
    const opcion = (await preguntar('Seleccione opción: ')).trim();
    if (opcion === '1') {
      const ciudades = leerCiudades();
      for (const [id, ciudad] of Object.entries(ciudades)) {
        const clima = ultimoClima[id];
        let detalle = 'sin datos todavía';
        if (clima && clima.error) detalle = clima.error;
        else if (clima && clima.ciudad === ciudad) detalle = `${clima.temperatura} ºC, ${clima.descripcion}`;
        console.log(`- ${id}: ${ciudad} -> ${detalle}`);
      }
    } else if (opcion === '2') {
      const id = (await preguntar('ID de la estación (ej. WS-01): ')).trim();
      const ciudad = (await preguntar('Ciudad (ej. Alicante,ES): ')).trim();
      if (!/^[A-Za-z0-9_-]{1,32}$/.test(id) || !ciudad || ciudad.includes('#')) {
        console.log('[WM_W] ID o ciudad no válidos.');
      } else {
        const ciudades = leerCiudades();
        ciudades[id] = ciudad;
        guardarCiudades(ciudades);
        console.log(`[WM_W] ${id} pasa a ${ciudad}; se usa en la próxima consulta (máx. 4 s).`);
      }
    } else if (opcion === '3') {
      const key = (await preguntar('Nueva API key: ')).trim();
      if (key) {
        fs.writeFileSync(RUTA_KEY, key + '\n', { mode: 0o600 });
        console.log('[WM_W] API key guardada; se usa en la próxima consulta.');
      }
    }
    setImmediate(mostrar);
  };
  mostrar();
}

console.log(`[WM_W] Consultando OpenWeather cada ${INTERVALO_MS / 1000} s; alertas a ${API_CENTRAL}`);
console.log(`[WM_W] Ciudades en ${RUTA_CIUDADES} (se pueden cambiar en marcha desde el fichero o el menú)`);
if (!CLAVE_WM_W) console.log('[WM_W] Aviso: falta CLAVE_WM_W, API_Central no aceptará las alertas');
bucle();
menu();
