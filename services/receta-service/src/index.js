/**
 * VitalLink - receta-service
 * MVP: RF-04/05 Receta Digital Firmada + FHIR R4
 * Patrones: Database per Service, Circuit Breaker, Retry, Outbox, FHIR Adapter
 */
const express = require('express');
const { Pool } = require('pg');
const { Kafka } = require('kafkajs');
const CircuitBreaker = require('opossum');
const axios = require('axios');

const app = express();
app.use(express.json());
const PORT = process.env.PORT || 3003;

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const kafka = new Kafka({ clientId: 'receta-service', brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(',') });
const producer = kafka.producer();

async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS recetas (
      id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      cita_id UUID NOT NULL,
      medico_id VARCHAR(50) NOT NULL,
      paciente_id VARCHAR(50) NOT NULL,
      medicamentos JSONB NOT NULL,
      estado VARCHAR(20) DEFAULT 'BORRADOR',
      firma_digital TEXT,
      codigo_verificacion VARCHAR(20),
      fhir_bundle JSONB,
      created_at TIMESTAMP DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS outbox (
      id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
      aggregate_id UUID NOT NULL,
      event_type VARCHAR(50) NOT NULL,
      payload JSONB NOT NULL,
      published BOOLEAN DEFAULT FALSE
    );
  `);
  console.log('[receta-service] DB inicializada');
}

// Circuit Breaker para Firma Digital externa (RNF-01 resiliencia)
async function firmaExternaCall(payload) {
  // En demo: mock que falla 30% para probar Circuit Breaker
  if (Math.random() < 0.3) throw new Error('Firma service timeout');
  // En prod: await axios.post(process.env.FIRMA_SERVICE_URL, payload, { timeout: 3000 })
  return {
    firmaDigital: `FIRMA-PKI-SHA256-${Date.now()}`,
    codigoVerificacion: `VL-${Math.random().toString(36).substring(2,8).toUpperCase()}`,
    timestamp: new Date().toISOString()
  };
}

const breakerOptions = {
  timeout: 3000,
  errorThresholdPercentage: 50,
  resetTimeout: 10000
};
const firmaBreaker = new CircuitBreaker(firmaExternaCall, breakerOptions);
firmaBreaker.on('open', () => console.log('[CircuitBreaker] FIRMA - Circuito ABIERTO'));
firmaBreaker.on('halfOpen', () => console.log('[CircuitBreaker] FIRMA - Half Open'));
firmaBreaker.fallback(() => ({ fallback: true, error: 'Servicio firma no disponible, reintento async' }));

app.post('/recetas', async (req, res) => {
  const { citaId, medicoId, pacienteId, medicamentos } = req.body;
  
  // Valida que la cita esté FINALIZADA (en prod: llamada a citas-service con Circuit Breaker)
  
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await client.query(
      `INSERT INTO recetas (cita_id, medico_id, paciente_id, medicamentos, estado)
       VALUES ($1, $2, $3, $4, 'BORRADOR') RETURNING *`,
      [citaId, medicoId, pacienteId || 'p-001', JSON.stringify(medicamentos)]
    );
    const receta = result.rows[0];

    // Intenta firmar con Circuit Breaker
    let firma;
    try {
      firma = await firmaBreaker.fire({ recetaId: receta.id, medicoId, hash: `hash-${receta.id}` });
    } catch (e) {
      firma = { fallback: true };
    }

    if (firma.fallback) {
      // Fallback: deja en BORRADOR para reintento async por worker
      await client.query(`INSERT INTO outbox (aggregate_id, event_type, payload) VALUES ($1, 'RecetaPendienteFirma', $2)`,
        [receta.id, JSON.stringify(receta)]);
      await client.query('COMMIT');
      return res.status(202).json({ ...receta, estado: 'BORRADOR', message: 'Firma pendiente, reintento automático', circuitState: firmaBreaker.opened ? 'OPEN' : 'CLOSED' });
    }

    // Firma OK -> genera FHIR Bundle
    const fhirBundle = {
      resourceType: 'Bundle',
      type: 'transaction',
      entry: [{
        resource: {
          resourceType: 'MedicationRequest',
          status: 'active',
          intent: 'order',
          medicationCodeableConcept: { text: medicamentos[0]?.nombre || 'Medicamento' },
          subject: { reference: `Patient/${pacienteId}` },
          requester: { reference: `Practitioner/${medicoId}` },
          dosageInstruction: [{ text: medicamentos[0]?.dosis || '1 cada 8h' }]
        }
      }]
    };

    await client.query(
      `UPDATE recetas SET estado='FIRMADA', firma_digital=$1, codigo_verificacion=$2, fhir_bundle=$3 WHERE id=$4`,
      [firma.firmaDigital, firma.codigoVerificacion, JSON.stringify(fhirBundle), receta.id]
    );
    await client.query(`INSERT INTO outbox (aggregate_id, event_type, payload) VALUES ($1, 'RecetaFirmada', $2)`,
      [receta.id, JSON.stringify({ recetaId: receta.id, codigo: firma.codigoVerificacion })]);

    await client.query('COMMIT');

    // Publica evento
    await producer.send({
      topic: 'receta-eventos',
      messages: [{ key: receta.id, value: JSON.stringify({ type: 'RecetaFirmada', payload: { recetaId: receta.id, codigo: firma.codigoVerificacion } }) }]
    });
    await pool.query(`UPDATE outbox SET published=true WHERE aggregate_id=$1`, [receta.id]);

    // En prod: POST a HAPI FHIR Server
    console.log(`[receta-service] Receta ${receta.id} FIRMADA codigo ${firma.codigoVerificacion} -> FHIR`);

    res.status(201).json({
      id: receta.id,
      estado: 'FIRMADA',
      firmaDigital: firma.firmaDigital,
      codigoVerificacion: firma.codigoVerificacion,
      fhirBundle,
      qrUrl: `https://vitallink.com/verificar/${firma.codigoVerificacion}`
    });

  } catch (err) {
    await client.query('ROLLBACK');
    console.error(err);
    res.status(500).json({ error: 'Error al emitir receta' });
  } finally {
    client.release();
  }
});

app.get('/recetas/:id', async (req, res) => {
  const r = await pool.query(`SELECT * FROM recetas WHERE id=$1`, [req.params.id]);
  if (!r.rows[0]) return res.status(404).json({ error: 'No encontrada' });
  res.json(r.rows[0]);
});

app.get('/health', (req, res) => res.json({
  service: 'receta-service',
  status: 'ok',
  circuit: firmaBreaker.stats,
  circuitState: firmaBreaker.opened ? 'OPEN' : firmaBreaker.halfOpen ? 'HALF_OPEN' : 'CLOSED',
  patterns: ['Database per Service','Circuit Breaker','Outbox','FHIR Adapter']
}));

async function start() {
  await initDB();
  await producer.connect();
  app.listen(PORT, () => console.log(`[receta-service] escuchando en :${PORT}`));
}
start();
