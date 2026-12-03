# ADR 002: Retry em tópicos separados por tier

**Status:** aceita (revisitar na fase 2)

## Contexto
Quando o destino falha, queremos tentar de novo depois de um intervalo crescente, sem travar as mensagens seguintes da mesma partição.

## Opções
1. **Retry bloqueante no próprio consumidor** (sleep + tentar de novo): simples, mas uma mensagem ruim trava a partição inteira.
2. **Tópicos de retry por tier de atraso** (escolhida): a mensagem falha, é republicada em `retry.fast|medium|slow` com o header `x-not-before`, e a partição principal segue andando.
3. `@RetryableTopic` do Spring Kafka: faz o mesmo de forma automática, mas esconde os mecanismos que queremos aprender. Boa referência para comparar depois.

## Decisão
Opção 2, com um listener (thread) por tier. Se a mensagem ainda não venceu, o consumidor faz `nack(duração)`: o offset volta e a thread dorme até o vencimento. Como todos os itens de um tier esperam o mesmo tempo, a cabeça da fila é sempre a próxima a vencer.

## Consequências
- **Ordem quebrada nos retries:** se a mensagem 1 falha e a 2 passa, o destino recebe 2 antes de 1. Receptores precisam tolerar isso (ex.: usar o timestamp do evento). Garantir ordem estrita exigiria bloquear a subscription inteira durante o retry.
- **At-least-once:** crash depois do HTTP 2xx e antes do ack gera duplicata. O header `X-Hookhub-Delivery-Id` é estável entre tentativas para o receptor deduplicar.
- `max.poll.interval.ms` precisa ser maior que o maior atraso (hoje 15 min). Alternativa: pausar/retomar a partição em vez de dormir.
