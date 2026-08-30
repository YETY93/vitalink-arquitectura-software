# VitalLink - Prototipo Cloud-Native (MVP)

**Curso:** Arquitectura de Software - 8vo Semestre  
**Caso:** VitalLink S.A. - Plataforma de Telemedicina  
**Prototipo MVP:** Demostración de arquitectura modular y escalable con 3 microservicios + 1 consumer (notif-service) — 5 patrones implementados, resto como diseño objetivo fase 2

[![Deploy](https://img.shields.io/badge/deploy-Render%20%7C%20Railway%20%7C%20AWS-blue)]()
[![Stack](https://img.shields.io/badge/stack-Node.js%20%7C%20Express%20%7C%20PostgreSQL%20%7C%20Redis%20%7C%20Kafka%20%7C%20Docker-green)]()

---

## 1. Objetivo del Prototipo

Este repositorio demuestra la viabilidad de la arquitectura propuesta para VitalLink. No implementa los 17 RF completos, sino los **3 flujos críticos del MVP** definidos en `VitalLink_Caso_Profesional.md`:

1.  **RF-02:** Agendar teleconsulta (con validación de disponibilidad y pago)
2.  **RF-03:** Teleconsulta por video (sala WebRTC + sala de espera)
3.  **RF-04/05:** Emisión de receta digital firmada (FHIR R4)

Cada flujo valida los principios de arquitectura modular y escalable y al menos 5 patrones cloud.

## 2. Arquitectura del Prototipo

```
[App Web/Móvil] -> [API Gateway :3000] -> [citas-service :3001] -> [PostgreSQL + Redis + Kafka] -> [notif-service :3005] (consumer Saga)
                                     |-> [video-service :3002] -> [Redis + S3 mock] (Bulkhead)
                                     `-> [receta-service :3003] -> [PostgreSQL + FHIR mock] (+ Circuit Breaker)
```

**Patrones IMPLEMENTADOS en el MVP (5) y dónde verlos:**

| Patrón | Dónde está implementado | Archivo de referencia |
|--------|-------------------------|------------------------|
| **API Gateway + BFF** | Gateway único que enruta, valida JWT y hace rate limiting | `api-gateway/index.js:15` |
| **Database per Service** | Cada servicio con su propia DB (citas-db, recetas-db) | `docker-compose.yml:22` |
| **CQRS (lectura/escritura)** | `citas-service` separa `GET /disponibilidad` (Redis) de `POST /citas` (PostgreSQL) | `services/citas-service/src/index.js:18` |
| **Outbox Pattern** | Transacción atómica: INSERT cita + INSERT outbox en la misma TX | `services/citas-service/src/index.js:55` |
| **Circuit Breaker** | Firma/Pagos con `opossum` + fallback | `services/receta-service/src/index.js:27` |
| **Cache-Aside** | Disponibilidad cacheada en Redis con TTL | `services/citas-service/src/index.js:18` |
| **Bulkhead** | Video aislado, no afecta citas | `services/video-service/src/index.js:10` |
| **Event-Driven / Saga coreografiada** | `notif-service` consume `cita-eventos` y `receta-eventos` | `services/notif-service/src/index.js:25` |

**Diseño objetivo (fase 2, no implementado en MVP):** Service Mesh/Istio mTLS, multi-región activa, OpenTelemetry, Karpenter/Spot. Ver `VitalLink_Informe_APA7-Final.docx:169`.

## 3. Estructura del Repositorio

```
prototipo-vitalink/
├── api-gateway/              # Kong simplificado en Express (puerto 3000)
├── services/
│   ├── citas-service/        # RF-02 - Agendamiento + CQRS + Outbox (3001)
│   ├── video-service/        # RF-03 - Sala WebRTC + Redis (3002) - Bulkhead
│   ├── receta-service/       # RF-04/05 - Receta + Firma + FHIR (3003) - Circuit Breaker
│   └── notif-service/        # Consumer Kafka Saga/Outbox (3005) - Event-Driven
├── tests/
│   ├── k6/carga-agendamiento.js  # Prueba carga p95 ≤800ms (RNF-02)
│   └── e2e/flujo-completo.sh     # E2E 3 microservicios + Postman collection
├── k8s/                      # Manifiestos Kubernetes + HPA (diseño, validado con k6)
├── docker-compose.yml        # Orquestación local (PostgreSQL x2, Redis, Kafka, Zookeeper)
├── .github/workflows/ci.yml  # Pipeline CI/CD
└── README.md
```

## 4. Cómo Ejecutar Localmente (2 minutos)

**Requisitos:** Docker y Docker Compose

```bash
# 1. Clonar
git clone https://github.com/YETY93/vitalink-arquitectura-software.git
cd vitalink-arquitectura-software

# 2. Levantar infraestructura + servicios
docker-compose up --build

# Servicios disponibles:
# API Gateway:        http://localhost:3000
# Citas Service:      http://localhost:3001/health
# Video Service:      http://localhost:3002/health
# Receta Service:     http://localhost:3003/health
# Notif Service:      http://localhost:3005/health  # Consumer Kafka Saga
# Kafka UI:           http://localhost:8080
# PostgreSQL Citas:   localhost:5432 (user/pass segun .env.example)
# Redis:              localhost:6379
```

**Probar el flujo completo con cURL:**

```bash
# 1. Consultar disponibilidad (CQRS + Cache-Aside)
curl http://localhost:3000/api/disponibilidad?medicoId=123&fecha=2026-08-30

# 2. Agendar cita (Outbox + Saga)
curl -X POST http://localhost:3000/api/citas \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"pacienteId":"p-001","medicoId":"m-123","slot":"2026-08-30T09:00:00Z","metodoPago":"PSE"}'

# 3. Crear sala de video
curl -X POST http://localhost:3000/api/video/salas/cita-001/iniciar -H "Authorization: Bearer mock-jwt"

# 4. Emitir receta firmada (Circuit Breaker)
curl -X POST http://localhost:3000/api/recetas \
  -H "Content-Type: application/json" \
  -d '{"citaId":"cita-001","medicoId":"m-123","medicamentos":[{"nombre":"Amoxicilina","dosis":"500mg"}]}'
```

## 5. Pruebas (evidencia para la nota)

```bash
# E2E (obligatorio)
./tests/e2e/flujo-completo.sh
# Ver consumer Saga
docker logs vitallink-notif --tail 20

# Carga k6 (RNF-02 p95 ≤800ms)
k6 run tests/k6/carga-agendamiento.js
# o con Docker
docker run --rm -i -v $PWD:/work -w /work grafana/k6 run tests/k6/carga-agendamiento.js
```
Resultados `tests/k6/resumen.json` van al informe como Figura 6 (p95). Postman collection en `tests/e2e/VitalLink.postman_collection.json`.

**Matriz de trazabilidad (Tabla 6 del informe):** RF→CasoUso→Clase→Patrón→RNF ver `tests/README.md`.

## 6. Despliegue en la Nube

El MVP es **cloud-deployable** en multi-AZ (una región, México Central):

*   **Opción PaaS (demo):** `Render`/`Railway` con `docker-compose.yml`.
*   **Opción Kubernetes:** `kubectl apply -f k8s/` (HPA 3→10 validado con k6).
*   **Fase 2 (diseño objetivo):** multi-región São Paulo + Istio mTLS + OpenTelemetry + Karpenter/Spot.
*   **CI/CD:** `.github/workflows/ci.yml` en cada push a `main`.

Ver `k8s/README.md` para AWS.

## 7. Commits Coherentes (para la rúbrica)

Este repo sigue commits semánticos:
```
feat: implementa API Gateway con rate limiting
feat(citas): agrega CQRS y Cache-Aside con Redis
feat(citas): implementa Outbox pattern con CDC
feat(pagos): agrega Circuit Breaker con opossum
chore: agrega docker-compose y k8s manifests
docs: actualiza README con instrucciones cloud
```

## 8. Qué Demostrar en el Video de 15 min

1.  Diagrama de despliegue objetivo vs MVP multi-AZ (0-3 min)
2.  `docker compose up` y health checks + `notif-service` logs (3-6 min)
3.  E2E `./tests/e2e/flujo-completo.sh` + Kafka UI eventos (6-10 min)
4.  Simular caída firma y ver Circuit Breaker OPEN + k6 p95 (10-13 min)
5.  Matriz trazabilidad + `kubectl get pods`/HPA (13-15 min)

---

## 9. Equipo y Entrega

**Curso:** Arquitectura de Software - VIII Semestre  
**Equipo:**
*   Yesid Rangel Orozco — Líder / Backend (Git: YETY93)

**Docente:** Edward Alfonso Villamizar Vallejo  
**Repositorio:** https://github.com/YETY93/vitalink-arquitectura-software  
**Informe PDF:** `VitalLink_Informe_APA7-Final.pdf` (ver LMS)  
**Video**

> **Estado:** README listo para entrega. Actualiza el enlace de YouTube cuando subas el video.
