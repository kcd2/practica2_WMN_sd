// Front: sirve la página del panel; los datos los pide el navegador a API_Central
// sin librerías, solo el módulo http de Node
const http = require('http');
const fs = require('fs');
const path = require('path');

const PUERTO = process.env.PORT || 8082;
const API_CENTRAL = (process.env.API_CENTRAL_URL || 'http://localhost:3000').replace(/\/$/, '');

http.createServer((req, res) => {
  const ruta = req.url.split('?')[0];
  // la dirección de API_Central va en una variable, no en el código de la página
  if (ruta === '/config.js') {
    res.writeHead(200, { 'Content-Type': 'application/javascript; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(`window.API_CENTRAL = ${JSON.stringify(API_CENTRAL)};\n`);
    return;
  }
  if (ruta === '/' || ruta === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), (err, html) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('No se encuentra index.html');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(html);
    });
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('No encontrado');
}).listen(PUERTO, () => {
  console.log(`[Front] Panel en http://localhost:${PUERTO} (datos de ${API_CENTRAL})`);
});
