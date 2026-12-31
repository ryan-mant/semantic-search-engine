# ADR-003: Observabilidade Distribuída (Stdout JSON + OpenTelemetry + Prometheus)

## Status
Aceito

## Contexto
Anteriormente, `CloudWatchLoggerAdapter` executava chamadas síncronas `boto3.put_log_events` protegidas por `threading.Lock()`, bloqueando o event loop `asyncio` da API FastAPI sob concorrência. Além disso, não havia correlação de traces entre API e Worker nem métricas Prometheus para monitorar latência e *consumer lag*.

## Decisão
1. **Logging 12-Factor não-bloqueante:** padronizar `StdoutJsonLogger` na API (e `ConsoleJsonLogger` no Worker) emitindo JSON estruturado em `stdout` com `trace_id` e `span_id` ativos; manter `CloudWatchLoggerAdapter` com modo opcional `background_worker=True` (fila limitada + thread daemon) para evitar bloqueio no caminho crítico.
2. **Tracing distribuído (OpenTelemetry):** propagar contexto W3C (`traceparent`) nos headers das mensagens Kafka (`KafkaEventPublisher` → `KafkaMessageConsumer`).
3. **Métricas Prometheus e Healthchecks:**
   - API expõe `/health/live`, `/health/ready` (verificando MongoDB, Kafka e ChromaDB) e `/metrics` (`api_http_requests_total`, `api_http_request_duration_seconds`).
   - Worker expõe `/health` e `/metrics` na porta `9100` (`worker_batches_total`, `worker_documents_indexed_total`, `worker_dlq_messages_total`, `worker_batch_size`, `worker_batch_duration_seconds` e `worker_kafka_consumer_lag`).

## Consequências
- **Positivas:** Zero bloqueio de event loop por logging, rastreamento ponta a ponta entre API e Worker e visibilidade imediata de gargalos e *consumer lag*.
- **Negativas / Trade-offs:** Em ambiente Kubernetes/ECS, assume-se um coletor de logs externo (FluentBit / CloudWatch Agent) lendo `stdout`. O `InMemoryRateLimiter` da API também é limitado a uma réplica (para escala horizontal com múltiplas réplicas, evoluir para Redis).
