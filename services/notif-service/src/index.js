/**
 * VitalLink - notif-service
 * Consumer Kafka real para demostrar Outbox + Saga coreografiada
 * Escucha: cita-eventos, receta-eventos, pago-eventos
 * Simula envío multicanal (Email/SMS/Push) con Circuit Breaker
 */
const { Kafka } = require('kafkajs');
const CircuitBreaker = require('opossum');

const kafka = new Kafka({
  clientId: 'notif-service',
  brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  retry: { retries: 8 }
});

const consumer = kafka.consumer({ groupId: 'notif-group' });

// Simula proveedor externo (SendGrid/Twilio) con 10% fallo para probar Circuit Breaker
async function sendExternal(channel, payload) {
  // Simular latencia 50-150ms
  await new Promise(r => setTimeout(r, 50 + Math.random()*100));
  if (Math.random() < 0.1) throw new Error(`${channel} provider timeout`);
  return { channel, status: 'sent', messageId: `msg-${Date.now()}` };
}

const breaker = new CircuitBreaker(sendExternal, {
  timeout: 2000,
  errorThresholdPercentage: 50,
  resetTimeout: 5000
});
breaker.on('open', () => console.log('[notif-service][CircuitBreaker] OPEN - pausando envíos'));
breaker.on('halfOpen', () => console.log('[notif-service][CircuitBreaker] HALF_OPEN - probando'));
breaker.fallback((channel) => ({ channel, status: 'queued', fallback: true }));

async function handleEvent(topic, message) {
  const key = message.key?.toString() || 'no-key';
  let event;
  try {
    event = JSON.parse(message.value.toString());
  } catch {
    event = { raw: message.value.toString() };
  }
  const type = event.type || topic;
  const payload = event.payload || event;
  
  console.log(`\n[notif-service] ← ${topic} | key=${key} | type=${type}`);
  console.log(`  payload: ${JSON.stringify(payload).slice(0, 200)}`);

  // Lógica de Saga coreografiada: reacciona sin coordinador central
  let channels = [];
  let template = '';

  if (type === 'CitaCreada' || topic === 'cita-eventos' && type === 'CitaCreada') {
    channels = ['push'];
    template = 'Cita pendiente de pago';
  } else if (type === 'CitaConfirmada') {
    channels = ['email', 'sms', 'push'];
    template = `Cita confirmada para ${payload.slot || payload.fecha || 'fecha'}`;
  } else if (type === 'RecetaFirmada') {
    channels = ['email', 'push'];
    template = `Receta ${payload.codigo || payload.recetaId} disponible - código verificación`;
  } else if (type === 'PagoRechazado') {
    channels = ['email', 'push'];
    template = 'Pago rechazado, reintenta';
  } else {
    channels = ['push'];
    template = `Evento ${type} recibido`;
  }

  for (const ch of channels) {
    try {
      const result = await breaker.fire(ch, { type, payload, template });
      if (result.fallback) {
        console.log(`  → [${ch}] QUEUED (fallback) template="${template}"`);
      } else {
        console.log(`  → [${ch}] SENT template="${template}" id=${result.messageId} (Circuit: ${breaker.opened ? 'OPEN' : 'CLOSED'})`);
      }
    } catch (err) {
      console.log(`  → [${ch}] FAILED ${err.message}`);
    }
  }

  // Auditoría: log estructurado para RNF-06 (7 años)
  const audit = {
    timestamp: new Date().toISOString(),
    topic, type, key,
    channels,
    breakerState: breaker.opened ? 'OPEN' : breaker.closed ? 'CLOSED' : 'HALF_OPEN',
    // En prod: INSERT en tabla auditoria o S3
  };
  console.log(`  ↳ audit: ${JSON.stringify(audit)}`);
}

async function start() {
  await consumer.connect();
  await consumer.subscribe({ topics: ['cita-eventos', 'receta-eventos', 'pago-eventos'], fromBeginning: false });
  console.log('[notif-service] Consumer conectado, esperando eventos en cita-eventos, receta-eventos, pago-eventos...');
  console.log('[notif-service] Patrones: Event-Driven, Saga coreografiada, Circuit Breaker, Outbox consumer');

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        await handleEvent(topic, message);
      } catch (err) {
        console.error('[notif-service] Error handling', err);
      }
    }
  });

  // Health endpoint para docker-compose
  const express = require('express');
  const app = express();
  app.get('/health', (req, res) => res.json({
    service: 'notif-service',
    status: 'ok',
    subscribed: ['cita-eventos','receta-eventos','pago-eventos'],
    circuit: breaker.stats,
    circuitState: breaker.opened ? 'OPEN' : breaker.halfOpen ? 'HALF_OPEN' : 'CLOSED',
    patterns: ['Event-Driven','Saga coreografiada','Circuit Breaker','Consumer Outbox']
  }));
  const PORT = process.env.PORT || 3005;
  app.listen(PORT, () => console.log(`[notif-service] health en :${PORT}/health`));
}

start().catch(err => {
  console.error('[notif-service] Fatal', err);
  process.exit(1);
});

// Graceful shutdown
process.on('SIGTERM', async () => {
  await consumer.disconnect();
  process.exit(0);
});
