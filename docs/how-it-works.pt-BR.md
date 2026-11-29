# Como funciona

Guia de estudo: o que cada parte faz, por que foi feita assim e o que perguntariam numa entrevista sobre ela.

## O problema

Em sistemas distribuídos, "fazer exatamente uma vez" não existe de graça. O cliente repete o `POST` porque a resposta
se perdeu. O broker entrega a mesma mensagem duas vezes. O processo morre entre gravar no banco e publicar no Kafka.
Este starter junta as três defesas clássicas, extraídas do serviço de pagamentos do vintem:

| Defesa | Protege contra | Tabela |
|---|---|---|
| Idempotency key | Cliente repetindo a requisição | `idempotency_record` |
| Outbox transacional | Evento perdido ou evento de algo que não aconteceu | `outbox_message` |
| Inbox | Consumidor processando a mesma mensagem duas vezes | `inbox_message` |

## Idempotência (`Idempotency.execute`)

1. O cliente manda `Idempotency-Key`. O serviço calcula um fingerprint: SHA-256 da operação mais o JSON do pedido,
   com as chaves do mapa ordenadas para que a ordem dos campos não mude o hash.
2. Dentro de uma transação, `INSERT … ON CONFLICT DO NOTHING` em `(scope, key)`:
   - Se inseriu, é a primeira vez: roda o trabalho e grava status e corpo da resposta na **mesma** transação.
   - Se não inseriu, lê a linha. Com fingerprint diferente, a resposta é 409 (chave reutilizada para outro pedido).
     Com status `DONE`, devolve a resposta gravada, igual byte a byte, com `Idempotent-Replayed: true`.
3. **Concorrência:** duas requisições iguais ao mesmo tempo. O segundo `INSERT` fica bloqueado pelo lock da linha
   ainda não commitada. Quando a primeira commita, o segundo vê a linha `DONE` e faz replay. Se a primeira der
   rollback, o segundo insere e roda o trabalho. Quem faz isso é o Postgres; não há lock em memória.
4. **Falha no trabalho:** a exceção desfaz tudo, inclusive a reserva da chave, e o cliente pode tentar de novo.

Perguntas de entrevista:
- *Por que o corpo é `TEXT` e não `JSONB`?* O JSONB reordena chaves, e o replay tem de ser idêntico.
- *Por que existe o `scope`?* Para que dois clientes (tenants) possam usar a mesma chave sem colidir.
- *E se o trabalho chamar outro serviço e só terminar depois?* Use o `IdempotencyStore` direto (`claim`, depois
  `complete` ou `release`). Quem chegar no meio recebe 409 "in progress".

## Outbox (`Outbox.append` + `OutboxRelay`)

Gravar no banco e publicar no Kafka são duas operações sem transação comum. A saída é gravar o evento numa tabela,
na mesma transação da mudança, e publicar depois.

- `append` exige uma transação ativa. Sem ela, o evento e a mudança poderiam se separar.
- O relay roda numa thread própria do starter. Ele faz `SELECT … ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED`: duas
  instâncias pegam lotes diferentes sem se bloquear.
- Ele envia cada mensagem, espera o ack e marca `published_at`. Se uma falhar, incrementa `attempts`, grava
  `last_error` e **para o lote**, para que uma mensagem posterior não passe na frente.
- A entrega é **pelo menos uma vez**: se o processo cair depois do ack e antes do commit, a mensagem sai de novo.
  Por isso cada mensagem tem um `message-id` estável.

Perguntas de entrevista:
- *Por que não publicar direto no Kafka dentro da transação?* Se o commit falhar depois do publish, sai um evento
  de algo que não aconteceu. Se o publish falhar depois do commit, o evento se perde.
- *E a ordem?* Dentro de um relay, a ordem é garantida. Com várias instâncias, só por instância (ADR 0003).
- *Alternativa em escala?* CDC lendo o WAL (Debezium) no lugar do polling.

## Inbox (`Inbox.firstDelivery`)

O consumidor grava `(consumer, message_id)` com `ON CONFLICT DO NOTHING` na mesma transação do efeito. Se a linha já
existia, a entrega é repetida e é ignorada. Se a transação falhar, a marca some junto com o efeito, e a próxima
entrega tenta de novo.

## Limpeza

Uma tarefa (a cada 1h, por padrão) apaga:
- respostas idempotentes com mais de 24h;
- mensagens **publicadas** com mais de 7 dias;
- marcas do inbox com mais de 7 dias.

Mensagens não publicadas nunca são apagadas. Depois que a limpeza apaga a linha, uma chave ou um `message-id` repetido
conta como novo. A retenção não é checada na leitura: até a próxima limpeza, a linha antiga continua valendo.

## Onde olhar no código

- `starter/.../idempotency/IdempotencyStore.java`: o SQL da reserva da chave.
- `starter/.../outbox/OutboxRelay.java`: o laço do relay e a regra de parar no primeiro erro.
- `starter/.../autoconfigure/ReliabilityAutoConfiguration.java`: o que liga quando.
- `sample/`: um serviço de pedidos que usa as três peças, com o teste `OrderFlowTest`.
