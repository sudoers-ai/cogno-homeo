# Logging — convenção desta lib

Esta biblioteca **emite** logs; o **host configura** (handlers, formato, nível,
contexto de tenant). Regras:

1. Use `logging.getLogger(__name__)` no topo do módulo. Nada de handlers,
   formatters, `basicConfig` ou um `get_logger` próprio.
2. Mensagem = só o fato de domínio, em `key=value`, sempre lazy:
   `logger.info("provider=%s latency_ms=%.0f tokens_in=%d", p, ms, tin)`.
   NÃO coloque tenant_id / timestamp / channel na mensagem — o host injeta
   via contextvars + Filter no root logger (carimbado em todo LogRecord).
3. Níveis:
   - **ERROR**  → nunca aqui; erro fatal vira exceção e propaga (host loga ERROR).
                  Exceção documentada: `cogno_homeo.loop_beats` (ver abaixo).
   - **WARNING**→ condição recuperada/tratada (fallback, parse coercion, verify falho).
   - **INFO**   → marco caro e raro; NÃO happy-path por request.
   - **DEBUG**  → trace de fidelidade total (prompt/raw/scores). DEV-ONLY,
                  jamais ligado em produção multi-tenant. Redija secrets (apikey).
4. Controle de nível é por pacote: `logging.getLogger("<pacote>").setLevel(...)`.

O host anexa o handler (TenantFilter + JsonFormatter) ao root logger real;
veja `cogno/core/logging.py` no host como referência.

## Nota específica do cogno-homeo

Estado **operacional** (transições de circuit breaker, failover, retries) é
reportado pelo seam estruturado **`MetricsSink`** — não pelo `logging`. O host
pluga seu backend (Loki/Datadog/Prometheus) no `MetricsSink` e recebe esses
eventos como métricas. O `logging` aqui é **só DEBUG humano** (rastrear uma
tentativa individual durante desenvolvimento); não há WARNING/INFO duplicando o
que o `MetricsSink` já entrega. (As exceções são `cogno_homeo.loop_beats`, abaixo, que
escreve WARNING/ERROR porque é a sua única saída — não tem um seam equivalente — e uma
linha do `LeaderLane`, a de um job descartado.)

O `LeaderLane` (`cogno_homeo.lane`) segue a mesma regra: o que é operacional — um
job que levantou, um prazo que passou, uma batida que falhou — chega ao host pelos
callbacks `on_error` / `on_timeout` / `on_retry` / `on_beat_error`, e é o host que
decide o nível e o nome do evento. Os defaults desses callbacks só escrevem DEBUG:
`event=lane_job_failed` (um job que levantou ou terminou cancelado),
`event=lane_job_not_started` (uma linha da fila que não chegou a job, com
`reason=parse_failed`), `event=lane_retry` (algo de que a lane depende falhou e será
tentado de novo, com `step=` o passo), `event=lane_job_timeout` e
`event=lane_beat_failed`.

Há **uma** linha acima de DEBUG, que a própria lane escreve, com ou sem `on_error`:

- **evento:** `event=lane_job_dropped` — uma linha da fila em que o `parse` falhou
  `max_failures` vezes seguidas foi descartada;
- **campos:** `job=<resumo do id>` (os 12 primeiros dígitos hexadecimais do SHA-256 do
  `id` como texto), `failures=<n>`, `error=<tipo da exceção>`;
- **nível:** WARNING. Descartar é decisão da lane, e um host que não ligou o `on_error`
  perderia a linha em silêncio;
- **privacidade:** nunca a linha da fila nem o texto da exceção. O resumo serve para
  achar a linha a partir do `id`; não é segredo, porque um `id` curto se acha por
  tentativa.

## Nenhuma linha leva o texto de uma exceção

As exceções que este kernel trata são de quem o chama (o erro HTTP de um provedor, o
de um driver) e o texto delas pode citar o pedido, uma chave ou um dado pessoal. As
linhas e as mensagens levantadas aqui levam só a **classe** (`type(exc).__name__`), e
`tests/unit/test_no_exception_text_in_logs.py` confere o pacote inteiro. O texto chega
ao host por dois caminhos, que não são log: `AttemptRecord.error`, no `MetricsSink`, e a
exceção que os callbacks do `LeaderLane` recebem (com a linha crua da fila, quando ela não
chegou a job). O host que os registra leva só a classe: nem `str(exc)`, nem `exc_info`,
nem a linha. O que uma tarefa abandonada pela lane levanta depois também não vai ao log
do `asyncio`.

## Exceção: `cogno_homeo.loop_beats`

O notebook `LoopBeats` (`cogno_homeo.loop_beats`) é, com a linha `lane_job_dropped`
acima, a única parte desta lib que escreve **WARNING/ERROR** diretamente. Ele não tem
um seam estruturado equivalente ao `MetricsSink`: o seu único produto, além do estado que o host lê por
`snapshot()`/`states()`, é essa linha de log. Pelo método `LoopBeats.tick(...)`:

- **evento:** `event=loop_tick_failed` — um tick de um loop levantou;
- **campos:** `loop=<nome saneado>`, `consecutive=<n>`, `threshold=3`,
  `error=<tipo da exceção>`;
- **nível:** WARNING, e **ERROR a partir da 3.ª falha seguida** (`consecutive >= 3`);
- **privacidade:** só o **tipo** do erro, **nunca a mensagem** — um erro de driver
  pode trazer tenant, documento ou valores de SQL, e esta linha é lida por vizinhos
  do endpoint de saúde e por alertas. Uma cancelação não é um `Exception`: passa sem
  ser registada.

O logger é `cogno_homeo.loop_beats` (de `logging.getLogger(__name__)`): o host
configura o nível e o handler por esse nome, e filtros de alerta que leiam o nome
do logger devem apontar para ele.
