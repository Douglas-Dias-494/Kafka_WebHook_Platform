# Hookhub

Plataforma de entrega de webhooks sobre Apache Kafka. Projeto de estudo: o objetivo é aprender Kafka resolvendo um problema que todo SaaS tem, entregar eventos para sistemas de clientes de forma confiável (retry, backoff, dead-letter, assinatura, auditoria).

> **Estado atual:** esqueleto funcional escrito, ainda **não compilado nem executado** (o ambiente onde foi gerado não alcançava o Maven Central). Rode a seção "Primeiros passos" e corrija o que aparecer. Veja a seção "O que não foi verificado".

## Como funciona

```
 cliente ──POST /events──▶ [API] ──1 msg por subscription──▶ hookhub.deliveries   (chave = subscriptionId)
                                                                   │
                                                          DeliveryConsumer
                                                                   │  POST assinado (HMAC) ao destino
                                              ┌────────────────────┼─────────────────────┐
                                           2xx: SUCCESS       falhou, tem tentativas   falhou, esgotou
                                                                   │                       │
                                                      hookhub.deliveries.retry.fast|medium|slow   hookhub.deliveries.dlq
                                                                   │  (header x-not-before)
                                                             RetryConsumer ──▶ tenta de novo
```

Toda tentativa é gravada em `delivery_attempts` (Postgres), então dá para consultar o histórico de qualquer evento.

**Garantias:** entrega *at-least-once*. O receptor deve deduplicar por `X-Hookhub-Delivery-Id` (estável entre tentativas). Detalhes e trade-offs em `docs/adr/`.

## Primeiros passos

Requisitos: Java 21, Maven 3.9+, Docker.

```bash
docker compose up -d          # Kafka (KRaft), Kafka UI (http://localhost:8081) e Postgres
mvn test                      # testes unitários (o teste ponta a ponta precisa de Docker e é pulado sem ele)
mvn spring-boot:run
```

Depois use `http/hookhub.http` (IntelliJ ou REST Client do VS Code) ou curl:

```bash
# destino de teste embutido que falha 70% das vezes
curl -s -X POST localhost:8080/api/v1/subscriptions -H 'Content-Type: application/json' \
  -d '{"tenantId":"acme","url":"http://localhost:8080/mock/receiver?failRate=0.7"}'

# publica um evento
curl -s -X POST localhost:8080/api/v1/tenants/acme/events -H 'Content-Type: application/json' \
  -d '{"type":"order.created","data":{"orderId":42}}'

# histórico de tentativas (use o eventId retornado)
curl -s localhost:8080/api/v1/events/<eventId>/attempts
```

No Kafka UI, acompanhe os tópicos `hookhub.deliveries*` enquanto as mensagens passam pelos tiers de retry.

## Estrutura

| Pacote | Responsabilidade |
|---|---|
| `api` | Endpoints REST e fan-out do evento para o Kafka |
| `messaging` | Tópicos, publisher, consumers, roteamento de retry/DLQ |
| `delivery` | Chamada HTTP ao destino, assinatura HMAC, decisão sucesso/retry/DLQ |
| `domain` | Subscriptions e histórico de tentativas (JDBC) |
| `config` | Propriedades, criação dos tópicos, error handler do consumidor |
| `dev` | `/mock/receiver` (destino de teste; desligue com `hookhub.mock-receiver.enabled=false`) |

## Roadmap de estudo

Cada fase é um conjunto de exercícios com teste de falha associado.

1. **Rodar e entender a base.** Suba tudo, provoque falhas com o mock-receiver, acompanhe as mensagens no Kafka UI. Mate a aplicação no meio de uma entrega e veja o que acontece.
2. **Confiabilidade.** Idempotency-Key no ingest. Distinguir erro permanente (400/404/410) de retentável (5xx, timeout, 429) e respeitar `Retry-After`. Testes: mensagem duplicada, consumidor caindo no meio, destino lento.
3. **Isolamento e throughput.** Um destino lento atrasa a partição inteira (ADR 001). Circuit breaker por destino, rate limit por tenant, entrega assíncrona (virtual threads), trocar o `nack` por pause/resume (ADR 002).
4. **Observabilidade.** Prometheus + Grafana: consumer lag, taxa de sucesso por tier, p95 de entrega, tamanho da DLQ. Propagar um trace id pelos headers.
5. **Operação.** Endpoint para reprocessar a DLQ, desativar automaticamente destinos que falham sem parar, validação contra SSRF, versionamento do payload (Schema Registry/Avro como estudo).
6. **Kafka Streams (bônus).** Consumir o próprio fluxo de resultados para calcular taxa de falha por destino em janelas de tempo e alimentar a regra de desativação.
7. **Teste de carga.** k6 ou similar, com números e gargalo documentados no README (vale muito para portfólio).

## O que não foi verificado

- Compilação e execução dos testes (nenhuma foi feita; apenas checagem sintática com `javac`).
- Versão do Spring Boot (`3.5.7` no `pom.xml`): se o Maven não resolver, use a 3.5.x mais recente. A linha 3.5 sai de suporte OSS em 2026; migrar para 4.x é um bom exercício, mas exige ajustes (Jackson 3, etc.).
- Imagens do `docker-compose.yml` (`apache/kafka:3.9.0`, `provectuslabs/kafka-ui`).
- Teste ponta a ponta `EndToEndDeliveryTest` (Testcontainers).
