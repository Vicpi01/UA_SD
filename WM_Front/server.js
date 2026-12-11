// WM_Front - servidor del Front publico (solo lectura).
// Sirve la pagina de /public y reenvia SOLO peticiones GET de lectura a API_Central.
// Asi el navegador no necesita CORS ni conocer la direccion de CENTRAL, y el Front
// nunca puede enviar ordenes ni modificar nada (la API key no sale de CENTRAL).
"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");

const PUERTO = parseInt(process.env.PORT || "8080", 10);
const CENTRAL = (process.env.CENTRAL_API_URL || "").replace(/\/+$/, "");
const PUBLICO = path.join(__dirname, "public");
const PERMITIDAS = new Set(["/api/estaciones", "/api/operarios", "/api/riegos", "/api/eventos", "/api/estado"]);
const TIPOS = { ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml", ".ico": "image/x-icon" };

if (!CENTRAL) {
  console.error("Falta la variable CENTRAL_API_URL (p. ej. https://uasd-production-c612.up.railway.app)");
  process.exit(1);
}

function responder(res, codigo, tipo, cuerpo) {
  res.writeHead(codigo, { "Content-Type": tipo, "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff" });
  res.end(cuerpo);
}

async function reenviar(url, res) {
  try {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), 5000);
    const r = await fetch(CENTRAL + url.pathname, { signal: ctrl.signal, headers: { Accept: "application/json" } });
    clearTimeout(t);
    const txt = await r.text();
    responder(res, r.status, "application/json; charset=utf-8", txt);
  } catch (e) {
    responder(res, 502, "application/json; charset=utf-8", JSON.stringify({ error: "API_Central no disponible" }));
  }
}

http.createServer((req, res) => {
  let url;
  try { url = new URL(req.url, "http://x"); } catch (e) { return responder(res, 400, "text/plain", "peticion no valida"); }

  if (url.pathname === "/health") return responder(res, 200, "application/json", '{"status":"ok"}');

  if (url.pathname.startsWith("/api/")) {
    if (req.method !== "GET") return responder(res, 405, "application/json", '{"error":"el Front es de solo lectura"}');
    if (!PERMITIDAS.has(url.pathname)) return responder(res, 404, "application/json", '{"error":"ruta no disponible"}');
    return reenviar(url, res);
  }

  if (req.method !== "GET" && req.method !== "HEAD") return responder(res, 405, "text/plain", "metodo no permitido");
  const nombre = url.pathname === "/" ? "index.html" : path.normalize(decodeURIComponent(url.pathname)).replace(/^([/\\])+/, "");
  const ruta = path.join(PUBLICO, nombre);
  if (!ruta.startsWith(PUBLICO + path.sep)) return responder(res, 403, "text/plain", "prohibido");
  fs.readFile(ruta, (err, datos) => {
    if (err) return responder(res, 404, "text/plain", "no encontrado");
    responder(res, 200, TIPOS[path.extname(ruta)] || "application/octet-stream", datos);
  });
}).listen(PUERTO, "0.0.0.0", () => console.log(`WM_Front escuchando en el puerto ${PUERTO}, API_Central: ${CENTRAL}`));
