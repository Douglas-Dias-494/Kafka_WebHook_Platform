# Hookhub

Plataforma de entrega de webhooks sobre Apache Kafka. Projeto de estudo: o objetivo é aprender Kafka resolvendo um problema que todo SaaS tem, entregar eventos para sistemas de clientes de forma confiável (retry, backoff, dead-letter, assinatura, auditoria).

> **Estado atual:** o fluxo completo funciona (ingest, entrega assinada, retry em tiers, DLQ, histórico no Postgres) e tem testes unitários e um teste ponta a ponta com Kafka e Postgres reais (Testcontainers). Teste de carga, observabilidade e reprocessamento da DLQ ainda não foram feitos; veja o roadmap.

**Sobre este repositório:** é um projeto pessoal de estudo, não experiência profissional. A base inicial foi gerada com ajuda de IA; o objetivo é entender e evoluir cada parte. As decisões e seus trade-offs ficam registradas em [`docs/adr/`](docs/adr/).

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

**Garantias:** entrega *at-least-once*. O receptor deve deduplicar por `X-Hookhub-Delivery-Id` (estável entre tentativas).

**Falhas:** timeout, erro de rede, 429 e 5xx são retentáveis (até `max-attempts`, depois DLQ). Respostas 400, 404 e 410 são **permanentes** e vão direto para a DLQ, sem retry ([ADR 003](docs/adr/003-erro-permanente.md)).

**Decisões:**

| ADR | Tema |
|---|---|
| [001](docs/adr/001-chave-de-particao.md) | Chave de partição = `subscriptionId` |
| [002](docs/adr/002-retry-em-topicos.md) | Retry em tópicos separados por tier |
| [003](docs/adr/003-erro-permanente.md) | Erro permanente vai direto para a DLQ |

## Primeiros passos

Requisitos: Java 21, Maven 3.9+, Docker. As credenciais do Postgres (`hookhub`/`hookhub`) são só de desenvolvimento local.

```bash
docker compose up -d          # Kafka (KRaft), Kafka UI (http://localhost:8081) e Postgres
mvn test                      # unitários + ponta a ponta (este precisa de Docker e é pulado sem ele)
mvn spring-boot:run
```

O teste ponta a ponta usa Testcontainers 1.21.4 (fixado no `pom.xml`): versões anteriores não conversam com o Docker Engine 29.

## Demo

Com a aplicação rodando, use `http/hookhub.http` (IntelliJ Ultimate ou REST Client do VS Code) ou os comandos abaixo.

**Linux/macOS (curl):**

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

**Windows (PowerShell):**

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/v1/subscriptions -ContentType 'application/json' -Body '{"tenantId":"acme","url":"http://localhost:8080/mock/receiver?failRate=0.7"}'

$r = Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/v1/tenants/acme/events -ContentType 'application/json' -Body '{"type":"order.created","data":{"orderId":42}}'

(Invoke-RestMethod "http://localhost:8080/api/v1/events/$($r.eventId)/attempts") | Format-Table
```

Cenários para provocar com o mock-receiver (parâmetros da URL do destino):

| URL do destino | O que acontece |
|---|---|
| `/mock/receiver` | Sempre 200: sucesso na 1ª tentativa |
| `/mock/receiver?failRate=0.7` | 70% de falha: alguns retries até dar certo |
| `/mock/receiver?status=503` | Sempre falha retentável: 5 tentativas e DLQ |
| `/mock/receiver?status=404` | Falha permanente: DLQ na 1ª tentativa |
| `/mock/receiver?delayMs=15000` | Estoura o timeout de 10s: falha retentável |

No Kafka UI, acompanhe os tópicos `hookhub.deliveries*` enquanto as mensagens passam pelos tiers de retry, e olhe os headers (`x-attempt`, `x-not-before`, `x-last-error`) da DLQ.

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

Cada fase é um conjunto de exercícios com teste de falha associado. ✅ = feito, 🔶 = parcial.

1. ✅ **Rodar e entender a base.** Suba tudo, provoque falhas com o mock-receiver, acompanhe as mensagens no Kafka UI. Mate a aplicação no meio de uma entrega e veja o que acontece.
2. 🔶 **Confiabilidade.** ✅ Distinguir erro permanente (400/404/410) de retentável (ADR 003). Pendente: Idempotency-Key no ingest, respeitar `Retry-After` em 429. Testes pendentes: mensagem duplicada, consumidor caindo no meio, destino lento.
3. **Isolamento e throughput.** Um destino lento atrasa a partição inteira (ADR 001). Circuit breaker por destino, rate limit por tenant, entrega assíncrona (virtual threads), trocar o `nack` por pause/resume (ADR 002).
4. **Observabilidade.** Prometheus + Grafana: consumer lag, taxa de sucesso por tier, p95 de entrega, tamanho da DLQ. Propagar um trace id pelos headers.
5. **Operação.** Endpoint para reprocessar a DLQ, desativar automaticamente destinos que falham sem parar, validação contra SSRF, versionamento do payload (Schema Registry/Avro como estudo).
6. **Kafka Streams (bônus).** Consumir o próprio fluxo de resultados para calcular taxa de falha por destino em janelas de tempo e alimentar a regra de desativação.
7. **Teste de carga.** k6 ou similar, com números e gargalo documentados no README (vale muito para portfólio).

## Limitações conhecidas

- **Sem teste de carga:** não há números de throughput nem latência ainda (fase 7).
- **Head-of-line blocking:** um destino lento atrasa as outras subscriptions na mesma partição (ADR 001).
- **Retry bloqueia a thread:** o `nack` dorme até o vencimento; pause/resume é a evolução (ADR 002).
- **DLQ sem reprocessamento:** as mensagens ficam lá até expirar pela retenção do Kafka (7 dias por padrão).
- **Sem proteção contra SSRF:** a URL do destino aceita `localhost` por causa do mock-receiver.
- **Spring Boot 3.5.7:** a linha 3.5 sai de suporte OSS em 2026; migrar para 4.x é um exercício (Jackson 3, etc.).
- `provectuslabs/kafka-ui:latest` não tem versão fixa.
