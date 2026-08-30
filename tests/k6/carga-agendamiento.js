/**
 * VitalLink - Prueba de carga k6 para validar RNF-02 (p95 ≤800ms) y RNF-03 (escalabilidad)
 * Uso: k6 run tests/k6/carga-agendamiento.js
 * O con Docker: docker run --rm -i -v $PWD:/work -w /work grafana/k6 run tests/k6/carga-agendamiento.js
 */
import http from 'k6/http';
import { check, sleep, group } from 'k6';
import { Trend, Rate, Counter } from 'k6/metrics';

// Métricas custom para el informe
const disponibilidadLatency = new Trend('disponibilidad_latency', true);
const agendamientoLatency = new Trend('agendamiento_latency', true);
const errorRate = new Rate('error_rate');
const citasCreadas = new Counter('citas_creadas');

export const options = {
  stages: [
    { duration: '30s', target: 20 },   // ramp up a 20 VUs
    { duration: '1m', target: 50 },    // sostener 50 VUs (simula pico martes 7-9 AM)
    { duration: '30s', target: 100 },  // pico 100 VUs
    { duration: '30s', target: 0 },    // ramp down
  ],
  thresholds: {
    'http_req_failed': ['rate<0.01'], // <1% errores (RNF-01 99.95%)
    'disponibilidad_latency': ['p(95)<800'], // RNF-02
    'agendamiento_latency': ['p(95)<800'],
    'error_rate': ['rate<0.05'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const MEDICO_ID = 'm-123';

export default function () {
  // Grupo 1: Consultar disponibilidad (CQRS + Cache-Aside) - endpoint más crítico
  group('Disponibilidad (Cache-Aside)', () => {
    const fecha = '2026-08-30';
    const url = `${BASE_URL}/api/disponibilidad?medicoId=${MEDICO_ID}&fecha=${fecha}`;
    const res = http.get(url);
    
    disponibilidadLatency.add(res.timings.duration);
    errorRate.add(res.status !== 200);
    
    check(res, {
      'disponibilidad 200': (r) => r.status === 200,
      'disponibilidad p95 <800ms': (r) => r.timings.duration < 800,
      'disponibilidad tiene slots': (r) => {
        try {
          const body = JSON.parse(r.body);
          return Array.isArray(body) && body.length > 0;
        } catch { return false; }
      },
    });
  });

  sleep(0.5);

  // Grupo 2: Agendar cita (Outbox + Saga) - con Idempotency-Key
  group('Agendar Cita (Outbox)', () => {
    const payload = JSON.stringify({
      pacienteId: `p-${__VU}-${__ITER}`,
      medicoId: MEDICO_ID,
      slot: `2026-08-30T${String(9 + (__ITER % 6)).padStart(2,'0')}:00:00Z`,
      metodoPago: 'PSE',
    });
    const params = {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': `k6-${__VU}-${__ITER}-${Date.now()}`,
      },
    };
    const res = http.post(`${BASE_URL}/api/citas`, payload, params);
    agendamientoLatency.add(res.timings.duration);
    
    const ok = check(res, {
      'agendar 201 o 409 (slot tomado)': (r) => r.status === 201 || r.status === 409,
      'agendar p95 <800ms': (r) => r.timings.duration < 800,
    });
    if (res.status === 201) citasCreadas.add(1);
    errorRate.add(!ok);
  });

  sleep(1);
}

export function handleSummary(data) {
  // Genera resumen en consola y JSON para el informe
  const p95Disp = data.metrics.disponibilidad_latency ? data.metrics.disponibilidad_latency.values['p(95)'] : 0;
  const p95Agend = data.metrics.agendamiento_latency ? data.metrics.agendamiento_latency.values['p(95)'] : 0;
  console.log(`\n=== VitalLink RNF Validación ===`);
  console.log(`RNF-02 p95 disponibilidad: ${p95Disp.toFixed(2)}ms (objetivo ≤800ms) -> ${p95Disp < 800 ? '✓ PASS' : '✗ FAIL'}`);
  console.log(`RNF-02 p95 agendamiento: ${p95Agend.toFixed(2)}ms (objetivo ≤800ms) -> ${p95Agend < 800 ? '✓ PASS' : '✗ FAIL'}`);
  console.log(`RNF-01 error_rate: ${(data.metrics.error_rate.values.rate*100).toFixed(2)}% (objetivo <5%)`);
  console.log(`Citas creadas: ${data.metrics.citas_creadas.values.count}`);
  return {
    'stdout': JSON.stringify(data, null, 2),
    'tests/k6/resumen.json': JSON.stringify({
      rnf02_disponibilidad_p95: p95Disp,
      rnf02_agendamiento_p95: p95Agend,
      error_rate: data.metrics.error_rate.values.rate,
      citas_creadas: data.metrics.citas_creadas.values.count,
      timestamp: new Date().toISOString(),
    }, null, 2),
  };
}
