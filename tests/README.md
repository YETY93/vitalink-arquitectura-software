# Tests - VitalLink Prototipo

## E2E (obligatorio para sustentación)

Ejercita los 3 microservicios juntos y demuestra los 5 patrones del MVP.

```bash
# Levantar
docker compose up --build -d
# Esperar health
curl http://localhost:3000/health
# Ejecutar E2E
chmod +x tests/e2e/flujo-completo.sh
./tests/e2e/flujo-completo.sh
# Ver consumer Saga
docker logs vitallink-notif --tail 20
# Ver Kafka UI
open http://localhost:8080
```

También importar `tests/e2e/VitalLink.postman_collection.json` en Postman y dar Runner.

## Carga k6 (valida RNF-02 y RNF-03)

```bash
# Instalar k6: https://k6.io/docs/get-started/installation/
# O usar Docker
k6 run tests/k6/carga-agendamiento.js
# Con base URL distinta:
BASE_URL=http://localhost:3000 k6 run tests/k6/carga-agendamiento.js
```

**Thresholds:**
- `p95 disponibilidad <800ms` (RNF-02)
- `error_rate <1%` (RNF-01 99.95%)

El script genera `tests/k6/resumen.json` para pegar en el informe como evidencia.

## Matriz de trazabilidad (para el informe)

| RF | Caso Uso | Clase | Patrón | RNF | Evidencia |
|----|----------|-------|--------|-----|-----------|
| RF-02 Agendar | UC-04 | Cita | Outbox, CQRS, Cache | RNF-02,06 | `citas-service/src/index.js:55` + k6 p95 |
| RF-03 Video | UC-05 | SalaVideo | Bulkhead | RNF-01 | `video-service/src/index.js:10` + E2E |
| RF-04/05 Receta | UC-07 | RecetaDigital | Circuit Breaker | RNF-01 | `receta-service/src/index.js:27` + E2E |
| Flujo completo | UC-04→07 | - | Saga, Event-Driven | RNF-11→RNF-08 | `notif-service/src/index.js` + Kafka UI |

Incluir esta matriz en el informe como **Tabla 6** mejora la nota +0.5 según feedback.
