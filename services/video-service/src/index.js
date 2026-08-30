/**
 * VitalLink - video-service
 * MVP: RF-03 Teleconsulta WebRTC + Sala de Espera
 * Patrones: Bulkhead, Redis TTL, Service Isolation
 */
const express = require('express');
const Redis = require('ioredis');
const { v4: uuidv4 } = require('uuid');

const app = express();
app.use(express.json());
const PORT = process.env.PORT || 3002;
const redis = new Redis(process.env.REDIS_URL);

// Bulkhead: este servicio aislado no afecta a citas-service si cae
app.post('/salas/:citaId/iniciar', async (req, res) => {
  const { citaId } = req.params;
  const roomId = `room-${citaId}-${uuidv4().slice(0,8)}`;
  
  // Guarda sala en Redis con TTL 2h (sala de espera virtual)
  await redis.hset(`sala:${citaId}`, {
    roomId,
    webrtcRoomId: roomId,
    estado: 'ACTIVA',
    createdAt: new Date().toISOString()
  });
  await redis.expire(`sala:${citaId}`, 7200);
  
  // Notifica en canal pub/sub para sala de espera
  await redis.publish(`sala:${citaId}:eventos`, JSON.stringify({ type: 'SalaCreada', roomId }));

  console.log(`[video-service] Sala creada ${roomId} para cita ${citaId}`);
  res.status(201).json({
    roomId,
    webrtcConfig: {
      iceServers: [{ urls: 'stun:stun.l.google.com:19302' }],
      token: `mock-jwt-${roomId}` // En prod: JWT firmado con mediasoup
    },
    chatId: uuidv4(),
    expiresAt: new Date(Date.now() + 7200000).toISOString()
  });
});

app.post('/salas/:citaId/unir', async (req, res) => {
  const { citaId } = req.params;
  const { usuarioId, rol } = req.body;
  
  await redis.sadd(`sala:${citaId}:participantes`, `${rol}:${usuarioId}`);
  await redis.publish(`sala:${citaId}:eventos`, JSON.stringify({ type: 'ParticipanteUnido', usuarioId, rol }));
  
  res.json({ message: `${rol} ${usuarioId} unido a sala ${citaId}`, participantes: await redis.smembers(`sala:${citaId}:participantes`) });
});

app.post('/salas/:citaId/finalizar', async (req, res) => {
  const { citaId } = req.params;
  const sala = await redis.hgetall(`sala:${citaId}`);
  
  // Simula subida a S3 (en prod: S3 presigned URL)
  const grabacionUrl = `s3://vitallink-grabaciones/${citaId}/${sala.roomId}.webm`;
  await redis.hset(`sala:${citaId}`, { estado: 'FINALIZADA', grabacionUrl });
  
  console.log(`[video-service] Sala ${sala.roomId} finalizada -> ${grabacionUrl}`);
  res.json({ roomId: sala.roomId, estado: 'FINALIZADA', grabacionUrl });
});

app.get('/salas/:citaId', async (req, res) => {
  const sala = await redis.hgetall(`sala:${req.params.citaId}`);
  if (!sala.roomId) return res.status(404).json({ error: 'Sala no encontrada' });
  res.json(sala);
});

app.get('/health', (req, res) => res.json({ service: 'video-service', status: 'ok', patterns: ['Bulkhead','Redis Sala Espera'] }));

app.listen(PORT, () => console.log(`[video-service] escuchando en :${PORT}`));
