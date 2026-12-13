# 🚀 HookRoute Java - Motor Assíncrono de Webhooks com Observabilidade LGTM

> Backend Spring Boot para ingestão, roteamento, auditoria e entrega assíncrona de webhooks com PostgreSQL, transactional outbox, Redis Streams, replay operacional, DLQ, logs estruturados, OpenTelemetry ponta a ponta e stack completa **Grafana LGTM** (Loki, Grafana, Tempo e Mimir).

[![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.1-brightgreen?logo=springboot)](https://spring.io/projects/spring-boot)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue?logo=postgresql)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7-red?logo=redis)](https://redis.io/)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-OTLP-blueviolet?logo=opentelemetry)](https://opentelemetry.io/)
[![Grafana LGTM](https://img.shields.io/badge/Grafana-LGTM-F46800?logo=grafana)](https://grafana.com/)
[![Docker](https://img.shields.io/badge/Docker-Compose-blue?logo=docker)](https://www.docker.com/)

## 📋 Sobre o Projeto

O **HookRoute Java** recebe webhooks com baixa latência, persiste o evento e sua mensagem de outbox na mesma transação e responde com `202 Accepted`. A publicação no Redis e toda entrega externa são executadas por um worker independente, mantendo a API de ingestão desacoplada do processamento pesado.

Esta implementação preserva 100% do contrato público do [HookRoute NestJS](https://github.com/GabrielFeijo/hookroute) e eleva a engenharia para nível de produção com:
- **Domínio fortemente tipado com Enums** (`WebhookEventStatus`, `DeliveryAttemptStatus`, `OutboxStatus`, `CircuitState`, `EgressMode`, `HealthStatus` e enums de telemetria de cardinalidade controlada), eliminando strings mágicas e preservando a representação wire/SQL via `AttributeConverter`s JPA.
- **Logs super estruturados** em JSON (formato Logstash/ECS no console) enriquecidos com SLF4J fluent key-values (`eventId`, `jobId`, `attempt`, `correlationId`, `outcome`, `destination`) e exportados via **OpenTelemetry Logback Appender** para o **Grafana Loki** com metadados estruturados e correlação direta Log ↔ Trace.
- **Distributed Tracing ponta a ponta** com propagação W3C `traceparent` persistida no envelope do transactional outbox, conectando o `POST /api/ingestion/webhooks` da API ao `consume webhook-event` e `egress dispatch` do worker em um único trace no **Grafana Tempo** (com geração automática de Service Graph e métricas RED).
- **Métricas de negócio, runtime e infraestrutura** exportadas via OTLP para o **Grafana Mimir** (junto com exporters de PostgreSQL, Redis e auto-monitoramento do stack LGTM) e visualizadas em **4 dashboards Grafana pré-provisionados**.

---

## 🌐 Serviços e Portas Locais

| Serviço | URL | Descrição |
| --- | --- | --- |
| **Grafana (LGTM)** | [localhost:3000](http://localhost:3000) | Dashboards pré-provisionados (`admin` / `admin` ou leitura anônima) |
| **API** | [localhost:8080/api](http://localhost:8080/api) | Prefixo principal da API HookRoute |
| **Swagger / OpenAPI** | [localhost:8080/docs](http://localhost:8080/docs) | Documentação OpenAPI interativa |
| **Health Check** | [localhost:8080/api/health](http://localhost:8080/api/health) | Saúde do PostgreSQL e Redis |
| **Métricas da API** | [localhost:8080/api/metrics](http://localhost:8080/api/metrics) | Contadores operacionais protegidos por `x-admin-api-key` |
| **Prometheus (API)** | [localhost:8080/actuator/prometheus](http://localhost:8080/actuator/prometheus) | Endpoint Prometheus do Actuator da API |
| **Worker Health** | [localhost:8081/actuator/health](http://localhost:8081/actuator/health) | Saúde e probes do processo worker |
| **OTel Collector** | `localhost:4317` / `localhost:4318` | Recepção OTLP gRPC e HTTP (traces, métricas e logs) |
| **Loki / Tempo / Mimir** | `3100` / `3200` / `9009` | Backends de logs, traces distribuídos e séries temporais |
| **PostgreSQL / Redis** | `localhost:5432` / `localhost:6379` | Persistência transacional e Redis Streams |

> **Dica (Linux com Docker Desktop instalado):** para rodar diretamente no daemon Docker nativo do Linux (`/var/run/docker.sock`) sem passar pela VM QEMU do Docker Desktop, selecione o contexto padrão com `docker context use default`. Se a porta `5432` já estiver ocupada no host por outro banco local, defina `POSTGRES_PORT=55432 docker compose up -d --build`.

---

## 🚀 Início Rápido

### Pré-requisitos

- [Java 21](https://adoptium.net/) (para execução fora do Docker)
- [Docker](https://www.docker.com/get-started) e [Docker Compose](https://docs.docker.com/compose/)

### 1. Stack completa + Observabilidade LGTM via Docker

```bash
# Subir PostgreSQL, Redis, API, Worker, OTel Collector, Loki, Tempo, Mimir, Exporters e Grafana
docker compose up -d --build
```

Abra o **Command Center** diretamente em [http://localhost:3000/d/hookroute-overview/hookroute-command-center](http://localhost:3000/d/hookroute-overview/hookroute-command-center) e o **Swagger** em [http://localhost:8080/docs](http://localhost:8080/docs).

### 2. Gerar tráfego realista com k6 para alimentar os dashboards

O perfil `demo` dispara cenários simultâneos (entregas saudáveis, destinos lentos, falhas `503`/`422`/timeout com retries exponenciais e DLQ, abertura de circuit breaker, duplicatas idempotentes, payloads inválidos e replays operacionais):

```bash
K6_DURATION=2m docker compose --profile demo run --rm k6
```

### 3. Execução híbrida para desenvolvimento

```bash
cp .env.example .env
docker compose up -d postgres redis loki tempo mimir otel-collector grafana redis-exporter postgres-exporter
./mvnw clean install
./mvnw -pl hookroute-api -am spring-boot:run
./mvnw -pl hookroute-worker -am spring-boot:run
```

---

## 📊 Arquitetura de Observabilidade (OpenTelemetry + Grafana LGTM)

```text
                       ┌────────────────────┐
   Webhook HTTP POST ──▶   hookroute-api    │──┐
                       └─────────┬──────────┘  │
                                 │ TX única    │ OTLP/HTTP (4318)
                                 ▼             │ Traces + Metrics + Logs
                       ┌────────────────────┐  │
                       │     PostgreSQL     │  │
                       │ event + outbox     │  │
                       │ (+ traceparent)    │  │
                       └─────────┬──────────┘  │
                                 │             ▼
                       ┌─────────▼──────────┐  ┌─────────────────────────┐
                       │  hookroute-worker  │──▶ OpenTelemetry Collector │
                       │ outbox -> Redis -> │  └──┬─────────┬─────────┬──┘
                       │ lease -> egress    │     │         │         │
                       └─────────┬──────────┘     ▼         ▼         ▼
                                 │             ┌──────┐ ┌───────┐ ┌───────┐
                                 ▼             │ Loki │ │ Tempo │ │ Mimir │
                         External Webhook      └──┬───┘ └───┬───┘ └───▲───┘
                           Destination            │         │span RED │
                                                  │         └─────────┤
                                                  └─────────┬─────────┘
                                                            ▼
                                                       ┌─────────┐
                                                       │ Grafana │
                                                       └─────────┘
```

### Dashboards Pré-Provisionados (pasta `HookRoute` no Grafana)

1. **`HookRoute · Command Center` (`/d/hookroute-overview/hookroute-command-center`)** — Home padrão do Grafana. Exibe KPIs de SLO (throughput de ingestão, taxa de sucesso de entrega, p95 de ingestão e p95 end-to-end, mensagens em DLQ, eventos em voo, estado do circuit breaker, backlog e idade do outbox, ratio de duplicatas, rejeições HMAC e erros nos logs), séries temporais por etapa do pipeline, heatmap de processamento do worker, traces lentos/com erro e stream de alertas/erros.
2. **`HookRoute · Logs Explorer` (`/d/hookroute-logs/hookroute-logs-explorer`)** — Exploração de logs estruturados no Loki com filtros por serviço, severidade, `eventId`, `jobId`, `correlationId` e busca textual livre, distribuição por `outcome` e atalho clicável `TraceID` para abrir o trace correspondente no Tempo.
3. **`HookRoute · Traces & Service Map` (`/d/hookroute-traces/hookroute-traces-service-map`)** — Grafo de serviços (`nodeGraph`) construído automaticamente pelo `metrics_generator` do Tempo, métricas RED por operação (`http post`, `enqueue webhook-event`, `consume webhook-event`, `egress dispatch`) e tabelas TraceQL para inspeção da cascata `API → Outbox → Worker → Egress`.
4. **`HookRoute · JVM & Infrastructure` (`/d/hookroute-infra/hookroute-jvm-infrastructure`)** — Saúde das JVMs (heap, non-heap, buffers, pausas de GC, threads virtuais/plataforma, CPU), pools HikariCP, latência Lettuce/Redis, métricas de PostgreSQL (`pg_stat_database`, conexões, tuplas), Redis Streams/consumer groups e saúde interna do próprio stack LGTM.

Os dashboards são mantidos como código em `observability/grafana/tools/generate_dashboards.py` e validados contra o Grafana em execução via `python3 observability/grafana/tools/verify_dashboards.py`.

---

## 📦 Estrutura do Projeto

```text
hookroute-java/
├── hookroute-domain/                  # Regras e enums puros de domínio (zero Spring/JPA/Redis/HTTP)
│   └── src/main/java/.../domain/      # DeliveryJob, WebhookPayload, WebhookEventStatus, CircuitState, ...
│
├── hookroute-application/             # Casos de uso e portas da aplicação
│   └── src/main/java/.../application/
│
├── hookroute-infrastructure/          # JPA, Flyway, Redis, outbox, egress e observabilidade OTel
│   ├── src/main/java/.../infrastructure/
│   │   ├── config/                    # Configurações tipadas (HookRouteProperties) e beans
│   │   ├── messaging/                 # OutboxPublisher e WebhookStreamConsumer (com contexto W3C)
│   │   ├── observability/             # HookRouteMetrics, PipelineGaugeCollector, OTel Logback e enums de tags
│   │   ├── persistence/               # Entidades, AttributeConverters e repositories JPA
│   │   └── service/                   # Ingestão, lifecycle, replay, consultas e egress com circuit breaker
│   └── src/main/resources/            # Flyway migrations, logback-spring.xml e hookroute-observability.yml
│
├── hookroute-api/                     # Aplicação HTTP, DTOs, filtros HMAC/API key/correlation e OpenAPI
├── hookroute-worker/                  # Processo dedicado de publicação do outbox, consumo e entrega
├── observability/                     # Stack LGTM completa como código
│   ├── grafana/                       # Provisioning (datasources correlacionados) + dashboards + gerador/validador
│   ├── loki/                          # Configuração Loki 3 (OTLP nativo + structured metadata)
│   ├── tempo/                         # Configuração Tempo (OTLP + metrics-generator -> Mimir)
│   ├── mimir/                         # Configuração Mimir (OTLP + exemplars + resource attributes promovidos)
│   ├── otel-collector/                # Pipelines de traces, métricas e logs + filtro de ruído de polling
│   └── k6/                            # Gerador de carga mista realista com suporte a assinatura HMAC
├── docker-compose.yml                 # Stack completa (aplicação + infraestrutura + LGTM + perfil demo k6)
├── Dockerfile.api                     # Imagem multi-stage não-root da API (Java 21)
├── Dockerfile.worker                  # Imagem multi-stage não-root do worker (Java 21)
└── pom.xml                            # Agregador Maven multi-módulo
```

---

## 🔧 Configuração para Produção

```bash
export SPRING_DATASOURCE_URL=jdbc:postgresql://database:5432/hookroute
export SPRING_DATASOURCE_USERNAME=hookroute
export SPRING_DATASOURCE_PASSWORD=change-me
export SPRING_DATA_REDIS_URL=redis://redis:6379
export SPRING_PROFILES_ACTIVE=production
export HOOKROUTE_SECURITY_WEBHOOK_SECRET=replace-with-at-least-32-random-characters
export HOOKROUTE_SECURITY_ADMIN_API_KEY=replace-with-at-least-32-random-characters
export HOOKROUTE_EGRESS_MODE=real
export HOOKROUTE_EGRESS_ALLOW_PAYLOAD_SIMULATION=false
export OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318
export HOOKROUTE_ENVIRONMENT=production
```

---

## 📝 Comandos Disponíveis

```bash
# Build e testes
./mvnw clean verify

# Stack completa no Docker (aplicação + Grafana LGTM)
docker compose up -d --build
docker compose ps

# Tráfego realista de demonstração (k6)
K6_DURATION=2m docker compose --profile demo run --rm k6

# Regerar e validar 100% das queries dos dashboards contra o Grafana ativo
python3 observability/grafana/tools/generate_dashboards.py
python3 observability/grafana/tools/verify_dashboards.py
```
