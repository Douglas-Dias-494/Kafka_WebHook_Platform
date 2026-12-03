# ADR 001: Chave de partição = subscriptionId

**Status:** aceita (revisitar na fase 3)

## Contexto
Cada evento gera uma mensagem por subscription. Precisamos escolher a chave Kafka, que define a partição e, portanto, a ordenação e o isolamento entre destinos.

## Opções
| Chave | Ordem garantida | Problema |
|---|---|---|
| `tenantId` | por cliente (todos os destinos juntos) | Um destino lento atrasa todos os outros destinos do mesmo cliente (head-of-line blocking). Um cliente grande vira partição quente. |
| `subscriptionId` | por destino | Um destino lento só atrasa a si mesmo e quem cair na mesma partição. A carga se distribui melhor entre as partições. |
| sem chave | nenhuma | Distribuição perfeita, mas sem ordem alguma. |

## Decisão
`subscriptionId`. A ordem importa por destino (o receptor espera `order.created` antes de `order.paid`), mas não entre destinos diferentes.

## Consequências
- Um destino muito lento ainda atrasa outros que caiam na mesma partição. Mitigações a estudar: mais partições, circuit breaker por destino, pool de entrega assíncrono.
- A ordem só vale no caminho feliz. Uma mensagem que vai para retry é entregue depois das seguintes (ver ADR 002).
