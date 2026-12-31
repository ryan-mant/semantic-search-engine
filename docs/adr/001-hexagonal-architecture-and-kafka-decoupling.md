# ADR-001: Arquitetura Hexagonal e Desacoplamento API/Worker via Kafka

## Status
Aceito

## Contexto
A ingestão de documentos envolve I/O rápido (armazenamento do payload bruto e registro inicial) seguido de processamento CPU-bound (geração de embeddings `all-MiniLM-L6-v2` e indexação vetorial no ChromaDB). Executar a vetorização de forma síncrona na API FastAPI degradaria a latência de resposta e acoplaria o escalonamento da camada HTTP ao consumo de CPU/RAM do modelo de ML.

## Decisão
- Separar o sistema em dois serviços independentes (`API/` e `worker/`), cada um seguindo Arquitetura Hexagonal (Ports & Adapters).
- Comunicar os dois serviços de forma assíncrona via Apache Kafka (`document-events`), com commit manual de offsets (`enable.auto.commit = False`) no Worker, processamento em lote (`batch_size=16`) e Dead Letter Queue (`document-events-dlq`) para *poison pills*.
- Garantir isolamento de empacotamento para que `worker/` resolva seus próprios adapters (`worker/src/`), evitando colisão com `API/src/`.

## Consequências
- **Positivas:** API responde rápido (`201 Created` em `PENDING`), Worker escala horizontalmente de forma independente e falhas transitórias de ChromaDB/MongoDB não perdem mensagens (rewind + backoff exponencial com jitter).
- **Negativas / Trade-offs:** Consistência eventual entre a ingestão e a disponibilização do documento na busca semântica.
