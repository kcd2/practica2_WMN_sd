// WM_W: cada 4 s miro el clima de la ciudad de cada estación en OpenWeather
// si hiela (menos de 0 ºC) o llueve aviso a Central con una alerta por API_Central, y la cancelo cuando mejora
// no uso librerías: fetch y readline ya vienen con Node
const fs = require('fs');
const path = require('path');
const readline = require('readline');

// todo se configura fuera del código: variables de entorno y ficheros
const API_CENTRAL = process.env.API_CENTRAL_URL || 'http://localhost:3000';
const CLAVE_WM_W = process.env.CLAVE_WM_W || '';
const OPENWEATHER_URL = 'https://api.openweathermap.org/data/2.5/weather';
const RUTA_CIUDADES = path.join(__dirname, 'ciudades.txt');
const RUTA_KEY = path.join(__dirname, 'openweather_key.txt');

const SIN_OPENWEATHER = 'Imposible acceder al clima. Conexión con OpenWeather no disponible.';
const SIN_KEY = 'Falta la API key de OpenWeather (fichero openweather_key.txt u opción 3 del menú).';

let ultimoClima = {}; // id_ws -> último clima que he visto (para el menú)
let errorClimaAnterior = '';
let errorApiAnterior = '';
let ocupado = false; // para no empezar una vuelta si la anterior no ha acabado

// lee ciudades.txt (WS-01#Alicante,ES); lo leo en cada vuelta, así se puede cambiar sin reiniciar nada
function leerCiudades() {
  let ciudades = {};
  if (!fs.existsSync(RUTA_CIUDADES)) return ciudades;
  let lineas = fs.readFileSync(RUTA_CIUDADES, 'utf8').split('\n');
  for (let linea of lineas) {
    let trozos = linea.trim().split('#');
    if (trozos.length == 2 && trozos[0] != '' && trozos[1] != '') {
      ciudades[trozos[0]] = trozos[1];
    }
  }
  return ciudades;
}

// guarda las ciudades en el fichero (lo usa el menú)
function guardarCiudades(ciudades) {
  let texto = '';
  for (let id in ciudades) {
    texto += id + '#' + ciudades[id] + '\n';
  }
  fs.writeFileSync(RUTA_CIUDADES, texto);
}

// api key de OpenWeather: la del fichero (la cambia el menú) o la de la variable OPENWEATHER_KEY
function leerApiKey() {
  if (fs.existsSync(RUTA_KEY)) {
    let key = fs.readFileSync(RUTA_KEY, 'utf8').trim();
    if (key != '') return key;
  }
  return process.env.OPENWEATHER_KEY || '';
}

// enseño los avisos solo cuando cambian, para no llenar la pantalla cada 4 s
function avisarClima(error) {
  if (error != errorClimaAnterior) {
    if (error != '') console.log('[WM_W] ' + error);
    else console.log('[WM_W] Conexión con OpenWeather restablecida.');
    errorClimaAnterior = error;
  }
}

function avisarApi(error) {
  if (error != errorApiAnterior) {
    if (error != '') console.log('[WM_W] ' + error);
    else console.log('[WM_W] Conexión con API_Central restablecida.');
    errorApiAnterior = error;
  }
}

// pide el clima de una ciudad a OpenWeather, en ºC con units=metric
// devuelve {temperatura, descripcion, llueve} o {error}
async function consultarClima(ciudad, key) {
  let url = OPENWEATHER_URL + '?q=' + encodeURIComponent(ciudad) + '&appid=' + key + '&units=metric&lang=es';
  let res;
  try {
    res = await fetch(url, { signal: AbortSignal.timeout(3000) }); // si en 3 s no responde lo doy por caído
  } catch (err) {
    return { error: SIN_OPENWEATHER };
  }
  if (res.status == 401) return { error: 'OpenWeather no acepta la API key (revisa el fichero o la opción 3 del menú).' };
  if (res.status == 404) return { error: 'OpenWeather no conoce la ciudad ' + ciudad + '.' };
  if (res.status != 200) return { error: 'OpenWeather respondió ' + res.status + '.' };

  let datos = await res.json();
  let tiempo = datos.weather[0].main; // Clear, Clouds, Rain...
  let llueve = tiempo == 'Rain' || tiempo == 'Drizzle' || tiempo == 'Thunderstorm';
  return { temperatura: datos.main.temp, descripcion: datos.weather[0].description, llueve: llueve };
}

// petición a API_Central con la clave de WM_W (X-API-Key); devuelve el código http
async function api(metodo, ruta, cuerpo) {
  let opciones = { method: metodo, headers: { 'X-API-Key': CLAVE_WM_W }, signal: AbortSignal.timeout(3000) };
  if (cuerpo) {
    opciones.headers['Content-Type'] = 'application/json';
    opciones.body = JSON.stringify(cuerpo);
  }
  let res = await fetch(API_CENTRAL + ruta, opciones);
  if (res.status == 401 || res.status == 403) {
    throw new Error('API_Central no acepta la clave de WM_W (CLAVE_WM_W).');
  }
  return res;
}

// una vuelta: clima de cada ciudad, se lo mando a la API y creo o cancelo alertas
async function vuelta() {
  let ciudades = leerCiudades();
  let key = leerApiKey();

  // primero el clima de cada ciudad (una consulta por ciudad aunque la tengan varias estaciones)
  let porCiudad = {};
  let error = '';
  for (let id in ciudades) {
    let ciudad = ciudades[id];
    if (porCiudad[ciudad]) continue;
    if (key == '') porCiudad[ciudad] = { error: SIN_KEY };
    else porCiudad[ciudad] = await consultarClima(ciudad, key);
    if (porCiudad[ciudad].error && error == '') error = porCiudad[ciudad].error;
  }
  avisarClima(error);

  try {
    // las alertas que tiene Central ahora, así si WM_W se reinicia sigue donde lo dejó
    let res = await api('GET', '/api/alertas');
    let alertas = await res.json();
    let conAlerta = [];
    for (let alerta of alertas) conAlerta.push(alerta.id_ws);

    for (let id in ciudades) {
      let ciudad = ciudades[id];
      let clima = porCiudad[ciudad];
      ultimoClima[id] = { ciudad: ciudad, temperatura: clima.temperatura, descripcion: clima.descripcion, error: clima.error };

      // sin clima solo le paso el error a la API y no toco las alertas
      if (clima.error) {
        await api('PUT', '/api/clima/' + id, { ciudad: ciudad, error: clima.error });
        continue;
      }
      await api('PUT', '/api/clima/' + id, { ciudad: ciudad, temperatura: clima.temperatura, descripcion: clima.descripcion });

      let motivo = '';
      if (clima.temperatura < 0) motivo = 'Helada';
      else if (clima.llueve) motivo = 'Lluvia';

      if (motivo != '' && !conAlerta.includes(id)) {
        let r = await api('POST', '/api/alertas/' + id, { motivo: motivo, ciudad: ciudad, temperatura: clima.temperatura });
        if (r.status == 201) console.log('[WM_W] ALERTA ' + motivo + ' en ' + id + ' (' + ciudad + ', ' + clima.temperatura + ' ºC): aviso a Central para que la pare.');
        else if (r.status == 404) console.log('[WM_W] ' + id + ' no existe en Central.');
      } else if (motivo == '' && conAlerta.includes(id)) {
        let r = await api('DELETE', '/api/alertas/' + id);
        if (r.status == 200) console.log('[WM_W] Clima favorable en ' + id + ' (' + ciudad + ', ' + clima.temperatura + ' ºC): alerta cancelada.');
      }
    }

    // si quitan una estación del fichero con la alerta puesta, la cancelo para que no se quede bloqueada
    for (let id of conAlerta) {
      if (ciudades[id]) continue;
      let r = await api('DELETE', '/api/alertas/' + id);
      if (r.status == 200) console.log('[WM_W] ' + id + ' ya no está en ciudades.txt: alerta cancelada.');
    }
    avisarApi('');
  } catch (err) {
    if (err.message.startsWith('API_Central no acepta')) avisarApi(err.message);
    else avisarApi('Imposible conectar con API_Central (' + API_CENTRAL + '): las alertas no llegan a Central.');
  }
}

// cada 4 s una vuelta, como pide el enunciado
setInterval(async () => {
  if (ocupado) return;
  ocupado = true;
  try {
    await vuelta();
  } catch (err) {
    console.log('[WM_W] Error: ' + err.message);
  }
  ocupado = false;
}, 4000);

// menú para cambiar ciudades y api key sin reiniciar
const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
let paso = 'menu';  // en qué pregunta del menú estoy
let idElegido = '';

function mostrarMenu() {
  console.log('\n--- MENU WM_W ---');
  console.log('1. Ver ciudades y último clima');
  console.log('2. Cambiar la ciudad de una estación');
  console.log('3. Cambiar la API key de OpenWeather');
  process.stdout.write('Seleccione opción: ');
}

rl.on('line', (linea) => {
  linea = linea.trim();
  if (paso == 'menu') {
    if (linea == '1') {
      let ciudades = leerCiudades();
      for (let id in ciudades) {
        let clima = ultimoClima[id];
        let detalle = 'sin datos todavía';
        if (clima && clima.error) detalle = clima.error;
        else if (clima && clima.ciudad == ciudades[id]) detalle = clima.temperatura + ' ºC, ' + clima.descripcion;
        console.log('- ' + id + ': ' + ciudades[id] + ' -> ' + detalle);
      }
    } else if (linea == '2') {
      paso = 'id';
      process.stdout.write('ID de la estación (ej. WS-01): ');
      return;
    } else if (linea == '3') {
      paso = 'key';
      process.stdout.write('Nueva API key: ');
      return;
    }
  } else if (paso == 'id') {
    idElegido = linea;
    paso = 'ciudad';
    process.stdout.write('Ciudad (ej. Alicante,ES): ');
    return;
  } else if (paso == 'ciudad') {
    if (idElegido == '' || linea == '' || linea.includes('#')) {
      console.log('[WM_W] ID o ciudad no válidos.');
    } else {
      let ciudades = leerCiudades();
      ciudades[idElegido] = linea;
      guardarCiudades(ciudades);
      console.log('[WM_W] ' + idElegido + ' pasa a ' + linea + '; se usa en la próxima consulta (máx. 4 s).');
    }
  } else if (paso == 'key') {
    if (linea != '') {
      fs.writeFileSync(RUTA_KEY, linea + '\n');
      console.log('[WM_W] API key guardada; se usa en la próxima consulta.');
    }
  }
  paso = 'menu';
  mostrarMenu();
});

rl.on('close', () => console.log('[WM_W] Sin teclado: el menú queda desactivado (se puede editar ciudades.txt).'));

console.log('[WM_W] Consultando OpenWeather cada 4 s; alertas a ' + API_CENTRAL);
console.log('[WM_W] Ciudades en ' + RUTA_CIUDADES + ' (se pueden cambiar en marcha desde el fichero o el menú)');
if (CLAVE_WM_W == '') console.log('[WM_W] Aviso: falta CLAVE_WM_W, API_Central no aceptará las alertas');
mostrarMenu();
