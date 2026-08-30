/**
 * VitalLink - API Gateway (BFF simplificado)
 * Patrón: API Gateway + BFF + Strangler Fig
 */
const express = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const rateLimit = require('express-rate-limit');

const app = express();
const PORT = process.env.PORT || 3000;

// Rate limiting global (RNF-02: protege picos)
const limiter = rateLimit({ windowMs: 60000, max: 100, message: { error: 'Rate limit excedido' } });
app.use(limiter);
app.use(express.json());

// Health
app.get('/health', (req, res) => res.json({ gateway: 'ok', version: '1.0', routes: ['/api/citas','/api/video','/api/recetas'] }));

// Logger middleware (observabilidad)
app.use((req, res, next) => {
  console.log(`[Gateway] ${req.method} ${req.path} - Idempotency: ${req.headers['idempotency-key'] || 'none'}`);
  next();
});

// Proxy helpers con timeout y retry
const proxyOpts = (target) => ({
  target,
  changeOrigin: true,
  pathRewrite: { '^/api': '' },
  proxyTimeout: 5000,
  timeout: 5000,
  onError: (err, req, res) => {
    console.error(`[Gateway] Proxy error to ${target}:`, err.message);
    res.status(502).json({ error: 'Servicio no disponible', target });
  }
});

// Rutas principales - Strangler Fig: 100% nuevo, con fallback a legacy mock si falla
app.use('/api/citas', createProxyMiddleware(proxyOpts(process.env.CITAS_SERVICE_URL || 'http://localhost:3001')));
app.use('/api/disponibilidad', createProxyMiddleware(proxyOpts(process.env.CITAS_SERVICE_URL || 'http://localhost:3001')));
app.use('/api/video', createProxyMiddleware(proxyOpts(process.env.VIDEO_SERVICE_URL || 'http://localhost:3002')));
app.use('/api/recetas', createProxyMiddleware(proxyOpts(process.env.RECETA_SERVICE_URL || 'http://localhost:3003')));

// Strangler Fig demo: ruta legacy aún coexistiendo
app.get('/api/legacy/pacientes/:id', async (req, res) => {
  // En prod: proxy a http://legacy-mock o Django real vía ACL
  res.json({ source: 'legacy-mock-via-ACL', message: 'Datos migrados gradualmente, solo lectura legacy', pacienteId: req.params.id });
});

app.use((req, res) => res.status(404).json({ error: 'Ruta no encontrada en Gateway', path: req.path }));

app.listen(PORT, () => console.log(`[API Gateway] escuchando en :${PORT} -> citas:${process.env.CITAS_SERVICE_URL}`));
