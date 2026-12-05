# Central de Salas: agente A2A com MCP por dentro

Entrega do desafio **A Ponte**. O projeto tem dois processos separados:

- `servidor-mcp/`: servidor MCP v2 em Streamable HTTP stateless, na porta `7301`, com as tools de sala, o resource `politica://uso` e o ciclo MRTR da reserva.
- `agente/`: host MCP por dentro (descobre as tools, lê o resource e chama `reservar_sala`) e servidor A2A v1.0 por fora (Agent Card, `SendMessage`, `GetTask`), na porta `7300`.

Os dados de `dados/`, o validador e os exemplos de wire não foram alterados. As reservas vivem em memória; o `requestState` vive no token assinado e sobrevive a restart do servidor MCP.

## Como rodar

A partir de um clone limpo, na raiz do repositório:

```bash
git clone https://github.com/yagoportela/desafio-a2a-com-mcp.git
cd desafio-a2a-com-mcp

python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install --upgrade pip
python3 -m pip install -e ./servidor-mcp -e ./agente
```

> No Windows (PowerShell), os equivalentes são:
>
> ```powershell
> py -m venv .venv
> .\.venv\Scripts\Activate.ps1
> python -m pip install --upgrade pip
> python -m pip install -e .\servidor-mcp -e .\agente
> python -c "import secrets; print(secrets.token_hex(32))" > .request-state-secret
>
> # terminal 1 (na raiz do repositorio, com o .venv ativo)
> $env:REQUEST_STATE_SECRET = Get-Content .request-state-secret
> python servidor-mcp/main.py
> # terminal 2 (em outro PowerShell, ative o .venv de novo)
> python agente/main.py
> # terminal 3 (em outro PowerShell, ative o .venv de novo)
> python validador/validar.py --agente http://localhost:7300 --mcp http://localhost:7301
> ```

### Chave do `requestState`

A integridade do `requestState` usa `REQUEST_STATE_SECRET`. Gere uma chave de 32 bytes de aleatoriedade **uma única vez** e mantenha o mesmo valor entre reinícios:

```bash
python3 -c "import secrets; print(secrets.token_hex(32))" > .request-state-secret
export REQUEST_STATE_SECRET="$(cat .request-state-secret)"
```

O arquivo `.request-state-secret` está no `.gitignore` e não deve ser commitado. O valor usado na sua execução não aparece neste README. Se reiniciar o servidor MCP durante um fluxo pausado, exporte novamente o mesmo valor antes de subir o processo; é isso que mantém válido o `requestState` emitido antes do restart.

### Terminal 1: servidor MCP

```bash
. .venv/bin/activate
export REQUEST_STATE_SECRET="$(cat .request-state-secret)"
python3 servidor-mcp/main.py
```

O servidor sobe em `http://127.0.0.1:7301/mcp` e registra cada request em stderr com método, id e `traceparent`.

### Terminal 2: agente A2A

```bash
. .venv/bin/activate
python3 agente/main.py
```

O agente sobe em `http://localhost:7300`, com o card em `/.well-known/agent-card.json` e o endpoint JSON-RPC em `/a2a`. A porta pode ser alterada com `AGENTE_PORT` (ou `PORT`); o padrão é `7300`. O agente aponta para `MCP_URL`, cujo padrão é `http://127.0.0.1:7301/mcp`.

### Terminal 3: validador

```bash
. .venv/bin/activate
python3 validador/validar.py --agente http://localhost:7300 --mcp http://localhost:7301
```

Rode com os dois processos recém-iniciados: as reservas são em memória e uma execução anterior altera o estado da seguinte. Se for repetir o fluxo manual depois do validador (por exemplo, o pedido de `sala-garagem` das 14h às 15h), reinicie os dois processos antes, para voltar ao estado inicial de `dados/reservas.json`.

### Teste de restart do servidor MCP

Para conferir que o `requestState` não depende de memória do processo:

1. Peça uma reserva em conflito (por exemplo, `sala-garagem` das 14h às 15h do dia 03/11/2026) e guarde o `requestState` devolvido.
2. Pare o processo do servidor MCP.
3. Suba-o de novo com o mesmo `REQUEST_STATE_SECRET`.
4. Reenvie o retry com `inputResponses` e o `requestState` original. A reserva deve concluir normalmente.

O único estado de domínio que sobrevive ao processo é o que vai dentro do token; as reservas em si são intencionalmente em memória.

## Onde a ponte acontece

A ponte está em `agente/main.py`. Em `_processar_nova_task` (linhas 399–434), o resultado do `tools/call` é inspecionado em `resultado.get("resultType") == "input_required"` (linhas 424–426). Quando o servidor MCP pede informação, `_guardar_input_required` (linhas 346–354) extrai a única entrada de `inputRequests`, guarda `task.request_state`, `task.input_key` e `task.alternatives` (linhas 350–352) e chama `_definir_status(task, TASK_INPUT_REQUIRED, ...)`. `_definir_status` (linhas 301–308) grava o estado e a mensagem `alternativas: <ids>` no histórico da Task. A Task termina o request A2A em `TASK_STATE_INPUT_REQUIRED`; o `requestState` fica associado àquela Task e não entra em nenhuma resposta.

Na continuação, `_send_message` recebe `taskId` e o texto `escolha=<valor>`, e `_processar_retomada` (linhas 436–505) monta `inputResponses` com `action: "accept"` ou `action: "decline"` (linhas 446–459), coloca o `requestState` ecoado em `params["requestState"]` (linha 470) e chama `_mcp_request` (linhas 472–474). A retomada volta a Task para `TASK_STATE_WORKING` antes do retry. `_mcp_request` (linhas 157–192) cria um novo envelope JSON-RPC e obtém um id novo em `"id": _novo_id_jsonrpc()` (linha 165), usando o contador global `CONTADOR_IDS`. No servidor, `_retomar_reserva` (linhas 398–452) recebe esse retry, valida o estado selado, reconstrói o pedido original e conclui a reserva.

## Decisões técnicas

**`requestState`.** O token é protegido com HMAC-SHA256 no `_HmacRequestStateCodec` de `servidor-mcp/main.py` (linhas 216–249). O formato é `hmac-sha256-v1.<payload-base64url>.<assinatura-base64url>`; a assinatura cobre o prefixo e o payload e a comparação usa `hmac.compare_digest`. O payload é legível (o enunciado permite), mas qualquer adulteração falha na verificação. A chave vem exclusivamente de `REQUEST_STATE_SECRET` (`_segredo_request_state`, linhas 252–264), precisa ter no mínimo 32 bytes e não existe segredo hardcoded. O TTL é de 15 minutos (`REQUEST_STATE_TTL = 900`), aplicado tanto no payload interno quanto no `RequestStateSecurity` do SDK, que também verifica método, argumentos, audiência e expiração. O `RequestStateBoundary` do SDK faz a verificação antes de chamar a tool; além disso, `_montar_request_state` (linhas 274–287) carrega sala, início, fim, responsável e alternativas, e `_retomar_reserva` recusa com `-32602` qualquer argumento que divirja do que foi selado. O servidor não guarda nada em memória entre o `input_required` e o retry.

**Estado das Tasks.** Fica no dicionário `TASKS` de `agente/main.py` (linha 98), em memória. Cada `Task` guarda `arguments`, `request_state`, `input_key` e `alternatives` apenas no processo do agente. O método `snapshot` (linhas 85–94) serializa somente `id`, `contextId`, `status`, `history` e `artifacts`, portanto o `requestState` nunca aparece no card, no artifact ou em resposta A2A.

**Cliente MCP do agente.** O agente fala JSON-RPC do MCP por HTTP com `httpx`, sem importar a função da tool e sem usar um callback de elicitation do SDK. Isso é intencional: o agente precisa enxergar o `input_required` cru para transformá-lo em pausa da Task. O SDK oficial `mcp==2.3.0` é usado no servidor (`MCPServer`, `stateless_http=True`, `json_response=True`) e cuida do ciclo de tools/resources e da integridade do `requestState`.

**Envelope stateless e logging.** O `_McpRequestMiddleware` lê o corpo uma vez, registra método, id e `traceparent` no stderr e chama `_validar_transporte` antes de entregar o request ao SDK. Essa camada só rejeita (`-32602` para `_meta` ausente, `-32020` para header divergente) e não reescreve o protocolo; o restante do ciclo continua no SDK. O motivo de existir está no docstring de `_validar_transporte`: "O SDK ja faz essa checagem quando o header aponta para 2026-07-28, mas a classificacao dele manda versoes de handshake para o caminho legado." A camada garante a mesma regra para qualquer request e é o ponto onde o `traceparent` do `_meta` aparece no stderr.

**Trace context.** Em `agente/main.py`, o header `traceparent` da chamada A2A é lido em `a2a` (linha 650) e propagado por `_traceparent_para_mcp` (linhas 129–140), que preserva o `trace-id` e gera um novo `span-id` a cada request MCP. `_meta_mcp` (linhas 143–154) insere o valor em `_meta`; todos os requests do agente, inclusive `tools/list`, `resources/read` e o retry, levam o mesmo `trace-id`. O servidor registra esse valor no stderr.

**Determinismo e domínio.** O agente não usa LLM. O pedido é interpretado por regex e as decisões de sala (conflito, política, alternativas) ficam exclusivamente no servidor MCP. As reservas são em memória e não sobrevivem a restart, como permitido.

## Saída do validador

Saída completa da última execução, com os dois processos recém-iniciados:

```text
trace-id desta execucao: 1cc8c8254ff2d4c95ca4f2c793b0bf1b
procure esse valor no stderr do servidor MCP para conferir a propagacao do traceparent.

PASS 01 tools/list traz as tres tools
PASS 02 toda tool tem inputSchema de objeto
PASS 03 listar_salas devolve structuredContent e o mesmo JSON em texto
PASS 04 _meta sem protocolVersion devolve -32602 e HTTP 400
PASS 05 _meta sem clientCapabilities devolve -32602 e HTTP 400
PASS 06 tool inexistente e recusada, por -32602 ou por isError
PASS 07 resources/read de politica://uso devolve a politica
PASS 08 resources/read de URI inexistente devolve -32602
PASS 09 sala inexistente devolve isError com a mensagem exata
PASS 10 fora da janela devolve isError com a mensagem exata
PASS 11 duracao acima de 2h devolve isError com a mensagem exata
PASS 12 intervalo invertido devolve isError com a mensagem exata
PASS 13 conflito devolve input_required com inputRequests e requestState
PASS 14 a elicitation e form mode e oferece as alternativas na ordem certa
PASS 15 conflito sem a capability elicitation devolve -32021 e HTTP 400
PASS 16 retry com inputResponses e requestState conclui a reserva
PASS 17 requestState adulterado e rejeitado com -32602
PASS 18 argumentos adulterados no retry nao tomam efeito
PASS 19 recusa conclui sem reservar e sem isError
PASS 20 conflito sem alternativa possivel devolve isError com a mensagem exata

PASS 21 agent card responde 200 no well-known com JSON
PASS 22 o card declara a interface JSON-RPC com url e versao 1.0
PASS 23 o card declara a skill reservar-sala
PASS 24 SendMessage com sala livre conclui a Task
PASS 25 o artifact chama reserva e traz a versao da politica
PASS 26 GetTask devolve id, contextId e estado corrente
PASS 27 SendMessage com sala ocupada pausa a Task
PASS 28 a Task pausada lista as alternativas na ordem certa
PASS 29 escolha fora do enum mantem a Task pausada
PASS 30 a continuacao conclui a Task na sala escolhida
PASS 31 SendMessage em Task terminal e recusado
PASS 32 a recusa termina a Task em CANCELED
PASS 33 duas Tasks pausadas ao mesmo tempo concluem cada uma com a sua reserva
PASS 34 nenhuma resposta A2A carrega o requestState
PASS 35 sala inexistente termina a Task em FAILED com a mensagem da tool
PASS 36 o agente e deterministico: o mesmo pedido produz a mesma pausa

resumo: 36 passaram, 0 falharam, de 36 verificacoes
```
