# ADR 003: Erro permanente vai direto para a DLQ

**Status:** aceita

## Contexto
Toda resposta não-2xx era tratada como retentável. Um destino que responde 404 consumia todas as tentativas sem chance de sucesso, gerando chamadas inúteis e ocupando os consumidores de retry.

## Opções
1. **Repetir tudo** (como era): simples, mas desperdiça tentativas.
2. **Erro permanente vai direto para a DLQ** (escolhida): não insiste, e a mensagem fica guardada.
3. **Erro permanente é descartado**: menos ruído na DLQ, mas perde o evento.

## Decisão
Opção 2. São permanentes: 400, 404 e 410. Todo o resto continua retentável, inclusive 429, 5xx, timeout e os demais 4xx, por cautela. O resultado é registrado como `FAILED_DLQ`.

## Consequências
- Um 404 passageiro (ex.: destino no meio de um deploy) vai para a DLQ sem nova tentativa. Hoje não há reprocessamento da DLQ.
- A DLQ mistura erro permanente com tentativas esgotadas. Dá para distinguir pelo header `x-attempt` e pelo `x-last-error`.
- `Retry-After` em respostas 429 ainda não é respeitado.
