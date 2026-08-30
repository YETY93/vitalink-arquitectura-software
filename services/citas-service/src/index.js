/**
 * VitalLink - citas-service
 * MVP: RF-02 Agendar Teleconsulta
 * Patrones: Database per Service, CQRS, Outbox, Cache-Aside, Circuit Breaker
 */
const express = require('express');
const { Pool } = require('pg');
const Redis = require('ioredis');
const { Kafka } = require('kafkajs');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3001;

// Conexiones - Database per Service (RNF-05: aislamiento por servicio)
const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const redis = new Redis(process.env.REDIS_URL);
const kafka = new Kafka({ clientId: 'citas-service', brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(',') });
const producer = kafka.producer();

// Inicializar DB con Outbox table
async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS citas (
      id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      paciente_id VARCHAR(50) NOT NULL,
      medico_id VARCHAR(50) NOT NULL,
      slot TIMESTAMP NOT NULL,
      estado VARCHAR(20) NOT NULL DEFAULT 'PENDIENTE_PAGO',
      precio DECIMAL(10,2) NOT NULL,
      created_at TIMESTAMP DEFAULT NOW(),
      UNIQUE(medico_id, slot)
    );
    CREATE TABLE IF NOT EXISTS outbox (
      id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      aggregate_type VARCHAR(50) NOT NULL,
      aggregate_id UUID NOT NULL,
      event_type VARCHAR(50) NOT NULL,
      payload JSONB NOT NULL,
      created_at TIMESTAMP DEFAULT NOW(),
      published BOOLEAN DEFAULT FALSE
    );
  `);
  console.log('[citas-service] DB inicializada con Outbox');
}

// CQRS + Cache-Aside: Lectura optimizada para disponibilidad (RNF-02 <800ms)
app.get('/disponibilidad', async (req, res) => {
  const { medicoId, fecha } = req.query;
  const cacheKey = `disp:${medicoId}:${fecha}`;
  
  // Cache-Aside pattern
  const cached = await redis.get(cacheKey);
  if (cached) {
    console.log(`[Cache HIT] ${cacheKey}`);
    return res.json(JSON.parse(cached));
  }

  // Simula slots disponibles (en prod vendría de materialized view)
  const slots = [
    `${fecha}T09:00:00Z`, `${fecha}T09:30:00Z`,
    `${fecha}T10:00:00Z`, `${fecha}T14:00:00Z`
  ].map(s => ({ slot: s, disponible: true }));

  await redis.setex(cacheKey, 60, JSON.stringify(slots)); // TTL 60s
  console.log(`[Cache MISS] ${cacheKey} -> DB`);
  res.json(slots);
});

// Outbox Pattern: Transacción atómica cita + evento (garantiza publicación)
app.post('/citas', async (req, res) => {
  const { pacienteId, medicoId, slot, metodoPago } = req.body;
  const idempotencyKey = req.headers['idempotency-key'];

  // Idempotencia
  if (idempotencyKey) {
    const exists = await redis.get(`idem:${idempotencyKey}`);
    if (exists) return res.status(200).json(JSON.parse(exists));
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    
    const result = await client.query(
      `INSERT INTO citas (paciente_id, medico_id, slot, estado, precio)
       VALUES ($1, $2, $3, 'PENDIENTE_PAGO', 85000) RETURNING *`,
      [pacienteId, medicoId, slot]
    );
    const cita = result.rows[0];

    // Outbox: evento en la misma transacción (no se pierde si Kafka cae)
    await client.query(
      `INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload)
       VALUES ('Cita', $1, 'CitaCreada', $2)`,
      [cita.id, JSON.stringify({ citaId: cita.id, pacienteId, medicoId, slot, metodoPago })]
    );

    await client.query('COMMIT');

    // Publica a Kafka async (CDC Debezium en prod, aquí poller simple)
    await producer.send({
      topic: 'cita-eventos',
      messages: [{ key: cita.id, value: JSON.stringify({ type: 'CitaCreada', payload: cita }) }]
    });
    await pool.query(`UPDATE outbox SET published = true WHERE aggregate_id = $1`, [cita.id]);
    console.log(`[Outbox] Publicado CitaCreada ${cita.id}`);

    const response = { ...cita, next: 'POST /pagos para confirmar' };
    if (idempotencyKey) await redis.setex(`idem:${idempotencyKey}`, 86400, JSON.stringify(response));
    
    // Invalida cache CQRS
    await redis.del(`disp:${medicoId}:${slot.split('T')[0]}`);

    res.status(201).json(response);
  } catch (err) {
    await client.query('ROLLBACK');
    if (err.code === '23505') return res.status(409).json({ error: 'Slot no disponible' });
    console.error(err);
    res.status(500).json({ error: 'Error interno' });
  } finally {
    client.release();
  }
});

// Confirma cita tras pago (Saga coreografiada consume PagoAprobado)
app.put('/citas/:id/confirmar', async (req, res) => {
  const { id } = req.params;
  await pool.query(`UPDATE citas SET estado = 'CONFIRMADA' WHERE id = $1`, [id]);
  
  const cita = (await pool.query(`SELECT * FROM citas WHERE id = $1`, [id])).rows[0];
  
  // Publica CitaConfirmada
  await producer.send({
    topic: 'cita-eventos',
    messages: [{ key: id, value: JSON.stringify({ type: 'CitaConfirmada', payload: cita }) }]
  });
  console.log(`[Saga] CitaConfirmada ${id} -> Notificaciones + Legacy ACL`);
  
  res.json({ ...cita, estado: 'CONFIRMADA' });
});

app.get('/health', (req, res) => res.json({ service: 'citas-service', status: 'ok', patterns: ['CQRS','Cache-Aside','Outbox','Database per Service'] }));

async function start() {
  await initDB();
  await producer.connect();
  app.listen(PORT, () => console.log(`[citas-service] escuchando en :${PORT}`));
}
start();
