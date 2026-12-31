# ADR-002: Consistência na Ingestão — Compensação Explícita vs. Transactional Outbox

## Status
Aceito

## Contexto
O caso de uso `IngestDocumentUseCase` coordena três sistemas externos:
1. Upload do conteúdo bruto no S3 (`StoragePort.upload_stream`);
2. Persistência de metadados e status `PENDING` no MongoDB (`DocumentRepository.save`);
3. Publicação do evento no Kafka (`EventPublisher.publish_document_created`).

Sem tratamento de falha parcial, uma falha no MongoDB deixa objetos órfãos no S3, e uma falha no Kafka deixa documentos presos em `PENDING` indefinidamente.

## Decisão
Adotar **compensação explícita** no caso de uso em vez de *Transactional Outbox*:
- Se `DocumentRepository.save()` falhar após o upload no S3, acionar `StoragePort.delete(key)` para remover o objeto órfão.
- Se `EventPublisher.publish_document_created()` falhar após o `save()` no MongoDB, marcar o documento como `FAILED` via `update_status(id, "FAILED", error=...)` antes de propagar `DocumentIngestionError`.

## Alternativas Consideradas
- **Transactional Outbox no MongoDB:** descartado porque transações multi-documento no MongoDB exigem **Replica Set** (o ambiente atual opera em single-node) e o upload no S3 continuaria fora da transação. Em um domínio financeiro com PostgreSQL ACID (como no `payment-service`), Outbox é obrigatório; aqui, a compensação + retry idempotente do cliente oferece menor complexidade operacional.

## Consequências
- **Positivas:** Sem registros presos em `PENDING` nem arquivos órfãos no S3 em falhas comuns, mantendo o custo operacional baixo.
- **Negativas / Riscos residuais:** Se a própria chamada de compensação falhar durante uma queda simultânea de rede, ainda pode restar inconsistência pontual (mitigável futuramente com job de reconciliação periódica).
