"""Agente A2A da central de salas.

Por fora expoe o Agent Card e o binding JSON-RPC 2.0 da A2A v1.0. Por dentro
atua como host MCP stateless: descobre as tools, le a politica de uso e chama
`reservar_sala`, tratando `input_required` como pausa da Task e reenviando o
`requestState` no retry. Nao usa LLM: o pedido e interpretado por regex.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import re
import secrets
import sys
from dataclasses import dataclass, field
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

PORTA = int(os.environ.get("AGENTE_PORT", os.environ.get("PORT", "7300")))
BASE_URL = os.environ.get("AGENTE_BASE_URL", f"http://localhost:{PORTA}").rstrip("/")
A2A_URL = f"{BASE_URL}/a2a"
MCP_URL = os.environ.get("MCP_URL", "http://127.0.0.1:7301/mcp")

PROTOCOLO_MCP = "2026-07-28"
NOME_AGENTE = "agente-central-de-salas"
VERSAO_AGENTE = "1.0.0"

TASK_SUBMITTED = "TASK_STATE_SUBMITTED"
TASK_WORKING = "TASK_STATE_WORKING"
TASK_INPUT_REQUIRED = "TASK_STATE_INPUT_REQUIRED"
TASK_COMPLETED = "TASK_STATE_COMPLETED"
TASK_CANCELED = "TASK_STATE_CANCELED"
TASK_FAILED = "TASK_STATE_FAILED"

ESTADOS_TERMINAIS = {TASK_COMPLETED, TASK_CANCELED, TASK_FAILED}

PADRAO_RESERVA = re.compile(
    r"^\s*reservar\s+sala=(?P<sala>\S+)\s+"
    r"inicio=(?P<inicio>\S+)\s+"
    r"fim=(?P<fim>\S+)\s+"
    r"responsavel=(?P<responsavel>.+?)\s*$"
)
PADRAO_ESCOLHA = re.compile(r"^\s*escolha=(?P<escolha>\S+)\s*$")
PADRAO_TRACEPARENT = re.compile(
    r"^(?P<versao>[0-9a-fA-F]{2})-"
    r"(?P<trace_id>[0-9a-fA-F]{32})-"
    r"(?P<span_id>[0-9a-fA-F]{16})-"
    r"(?P<flags>[0-9a-fA-F]{2})$"
)
PADRAO_VERSAO_POLITICA = re.compile(r"^\s*versao:\s*(?P<versao>\S+)\s*$", re.MULTILINE)

CONTADOR_IDS = itertools.count(1)


class FalhaMCP(Exception):
    """Falha de comunicacao ou resposta invalida do servidor MCP."""


class ErroA2A(Exception):
    def __init__(self, codigo: int, mensagem: str) -> None:
        super().__init__(mensagem)
        self.codigo = codigo
        self.mensagem = mensagem


@dataclass
class Task:
    id: str
    context_id: str
    state: str = TASK_SUBMITTED
    status_message: dict[str, Any] | None = None
    history: list[dict[str, Any]] = field(default_factory=list)
    artifacts: list[dict[str, Any]] = field(default_factory=list)
    arguments: dict[str, str] | None = None
    request_state: str | None = None
    input_key: str | None = None
    alternatives: list[str] = field(default_factory=list)

    def snapshot(self) -> dict[str, Any]:
        status: dict[str, Any] = {"state": self.state}
        if self.status_message is not None:
            status["message"] = self.status_message
        return {
            "id": self.id,
            "contextId": self.context_id,
            "status": status,
            "history": self.history,
            "artifacts": self.artifacts,
        }


TASKS: dict[str, Task] = {}
DESCOBERTA_LOCK = asyncio.Lock()
POLITICA_VERSAO: str | None = None
TOOLS_DESCOBERTAS: set[str] = set()


# ---------------------------------------------------------------------------
# Helpers de protocolo.
# ---------------------------------------------------------------------------


def _novo_id_jsonrpc() -> int:
    return next(CONTADOR_IDS)


def _novo_task_id() -> str:
    return f"task-{secrets.token_hex(6)}"


def _novo_context_id() -> str:
    return f"ctx-{secrets.token_hex(6)}"


def _novo_message_id() -> str:
    return f"msg-{secrets.token_hex(6)}"


def _novo_artifact_id() -> str:
    return f"art-{secrets.token_hex(6)}"


def _traceparent_para_mcp(origem: str | None) -> str:
    """Mantem o trace-id do A2A e gera um span-id novo para cada request MCP."""
    if origem:
        casamento = PADRAO_TRACEPARENT.fullmatch(origem.strip())
        if casamento is not None:
            trace_id = casamento.group("trace_id")
            if trace_id != "0" * 32:
                return (
                    f"{casamento.group('versao')}-{trace_id}-"
                    f"{secrets.token_hex(8)}-{casamento.group('flags')}"
                )
    return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-01"


def _meta_mcp(traceparent: str | None) -> dict[str, Any]:
    return {
        "io.modelcontextprotocol/protocolVersion": PROTOCOLO_MCP,
        "io.modelcontextprotocol/clientInfo": {
            "name": NOME_AGENTE,
            "version": VERSAO_AGENTE,
        },
        "io.modelcontextprotocol/clientCapabilities": {
            "elicitation": {"form": {}}
        },
        "traceparent": _traceparent_para_mcp(traceparent),
    }


async def _mcp_request(
    metodo: str,
    params: dict[str, Any],
    traceparent: str | None,
    nome: str | None = None,
) -> dict[str, Any]:
    corpo = {
        "jsonrpc": "2.0",
        "id": _novo_id_jsonrpc(),
        "method": metodo,
        "params": {**params, "_meta": _meta_mcp(traceparent)},
    }
    cabecalhos = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": PROTOCOLO_MCP,
        "Mcp-Method": metodo,
    }
    if nome is not None:
        cabecalhos["Mcp-Name"] = nome

    try:
        async with httpx.AsyncClient(timeout=30.0) as cliente:
            resposta = await cliente.post(MCP_URL, json=corpo, headers=cabecalhos)
    except httpx.HTTPError as exc:
        raise FalhaMCP(f"Falha de comunicacao com o servidor MCP: {exc}") from exc

    try:
        dados = resposta.json()
    except ValueError as exc:
        raise FalhaMCP(
            f"Resposta invalida do servidor MCP (HTTP {resposta.status_code})"
        ) from exc
    if not isinstance(dados, dict):
        raise FalhaMCP("Resposta do servidor MCP nao e um objeto JSON-RPC")
    return dados


def _erro_mcp(resposta: dict[str, Any]) -> str | None:
    erro = resposta.get("error")
    if isinstance(erro, dict):
        return str(erro.get("message") or "Erro no servidor MCP")
    return None


def _texto_resultado(resultado: dict[str, Any]) -> str:
    partes = resultado.get("content") or []
    textos = [
        parte.get("text", "")
        for parte in partes
        if isinstance(parte, dict) and isinstance(parte.get("text"), str)
    ]
    return " ".join(textos).strip()


async def _garantir_descoberta(traceparent: str | None) -> None:
    """Faz tools/list e resources/read uma vez, antes da primeira tool call."""
    global POLITICA_VERSAO
    if POLITICA_VERSAO is not None:
        return

    async with DESCOBERTA_LOCK:
        if POLITICA_VERSAO is not None:
            return

        resposta = await _mcp_request("tools/list", {}, traceparent)
        erro = _erro_mcp(resposta)
        if erro is not None:
            raise FalhaMCP(erro)
        resultado = resposta.get("result") or {}
        tools = resultado.get("tools") or []
        nomes = {
            tool.get("name")
            for tool in tools
            if isinstance(tool, dict) and isinstance(tool.get("name"), str)
        }
        if "reservar_sala" not in nomes:
            raise FalhaMCP("Tool reservar_sala nao encontrada em tools/list")
        TOOLS_DESCOBERTAS.clear()
        TOOLS_DESCOBERTAS.update(nomes)

        resposta = await _mcp_request(
            "resources/read",
            {"uri": "politica://uso"},
            traceparent,
            nome="politica://uso",
        )
        erro = _erro_mcp(resposta)
        if erro is not None:
            raise FalhaMCP(erro)
        conteudos = (resposta.get("result") or {}).get("contents") or []
        texto = ""
        if conteudos and isinstance(conteudos[0], dict):
            texto = str(conteudos[0].get("text") or "")
        casamento = PADRAO_VERSAO_POLITICA.search(texto)
        if casamento is None:
            raise FalhaMCP(
                "Versao da politica nao encontrada em politica://uso"
            )
        POLITICA_VERSAO = casamento.group("versao")


# ---------------------------------------------------------------------------
# Helpers de A2A/Task.
# ---------------------------------------------------------------------------


def _texto_da_mensagem(mensagem: dict[str, Any]) -> str:
    partes = mensagem.get("parts") or []
    textos = [
        parte.get("text", "")
        for parte in partes
        if isinstance(parte, dict) and isinstance(parte.get("text"), str)
    ]
    return " ".join(textos)


def _mensagem_usuario(mensagem: dict[str, Any]) -> dict[str, Any]:
    partes = []
    for parte in mensagem.get("parts") or []:
        if isinstance(parte, dict) and isinstance(parte.get("text"), str):
            partes.append({"text": parte["text"]})
    resultado: dict[str, Any] = {
        "messageId": mensagem.get("messageId") or _novo_message_id(),
        "role": "ROLE_USER",
        "parts": partes,
    }
    if isinstance(mensagem.get("taskId"), str):
        resultado["taskId"] = mensagem["taskId"]
    if isinstance(mensagem.get("contextId"), str):
        resultado["contextId"] = mensagem["contextId"]
    return resultado


def _mensagem_agente(task: Task, texto: str) -> dict[str, Any]:
    return {
        "messageId": _novo_message_id(),
        "role": "ROLE_AGENT",
        "parts": [{"text": texto}],
        "taskId": task.id,
        "contextId": task.context_id,
    }


def _definir_status(task: Task, estado: str, texto: str | None = None) -> None:
    task.state = estado
    if texto is None:
        task.status_message = None
        return
    mensagem = _mensagem_agente(task, texto)
    task.status_message = mensagem
    task.history.append(mensagem)


def _limpar_estado_pausado(task: Task) -> None:
    task.arguments = None
    task.request_state = None
    task.input_key = None
    task.alternatives = []


def _texto_alternativas(alternativas: list[str]) -> str:
    return "alternativas: " + ", ".join(alternativas)


def _extrair_alternativas(resultado: dict[str, Any]) -> tuple[str, str, list[str]]:
    pedidos = resultado.get("inputRequests")
    if not isinstance(pedidos, dict) or len(pedidos) != 1:
        raise FalhaMCP("inputRequests deve ter exatamente uma entrada")
    chave, pedido = next(iter(pedidos.items()))
    params = pedido.get("params") if isinstance(pedido, dict) else None
    schema = params.get("requestedSchema") if isinstance(params, dict) else None
    propriedades = schema.get("properties") if isinstance(schema, dict) else None
    sala = propriedades.get("sala") if isinstance(propriedades, dict) else None
    alternativas: list[str] = []
    if isinstance(sala, dict):
        enum = sala.get("enum")
        if isinstance(enum, list):
            alternativas = [item for item in enum if isinstance(item, str)]
        elif isinstance(sala.get("const"), str):
            alternativas = [sala["const"]]
    estado = resultado.get("requestState")
    if not isinstance(estado, str) or not estado:
        raise FalhaMCP("input_required sem requestState")
    if not alternativas:
        raise FalhaMCP("input_required sem alternativas")
    return str(chave), estado, alternativas


def _guardar_input_required(
    task: Task, resultado: dict[str, Any], arguments: dict[str, str]
) -> None:
    chave, estado, alternativas = _extrair_alternativas(resultado)
    task.arguments = dict(arguments)
    task.request_state = estado
    task.input_key = chave
    task.alternatives = alternativas
    _definir_status(task, TASK_INPUT_REQUIRED, _texto_alternativas(alternativas))


def _montar_artifact(dados: dict[str, Any]) -> dict[str, Any]:
    conteudo = {
        "reserva": dados.get("reserva"),
        "sala": dados.get("sala"),
        "inicio": dados.get("inicio"),
        "fim": dados.get("fim"),
        "responsavel": dados.get("responsavel"),
        "politica": POLITICA_VERSAO or dados.get("politica"),
    }
    return {
        "artifactId": _novo_artifact_id(),
        "name": "reserva",
        "parts": [{"text": json.dumps(conteudo, ensure_ascii=False)}],
    }


def _concluir(task: Task, resultado: dict[str, Any]) -> None:
    dados = resultado.get("structuredContent")
    if not isinstance(dados, dict):
        try:
            dados = json.loads(_texto_resultado(resultado))
        except (ValueError, TypeError):
            dados = {}
    if not isinstance(dados, dict):
        dados = {}
    task.artifacts = [_montar_artifact(dados)]
    reserva = dados.get("reserva")
    sala = dados.get("sala")
    if isinstance(reserva, str) and isinstance(sala, str):
        texto = f"Reserva {reserva} confirmada na {sala}."
    else:
        texto = "Reserva concluida."
    _definir_status(task, TASK_COMPLETED, texto)
    _limpar_estado_pausado(task)


def _falhar(task: Task, mensagem: str) -> None:
    task.artifacts = []
    _definir_status(task, TASK_FAILED, mensagem)
    _limpar_estado_pausado(task)


async def _processar_nova_task(
    task: Task, arguments: dict[str, str], traceparent: str | None
) -> None:
    task.state = TASK_WORKING
    try:
        await _garantir_descoberta(traceparent)
        resposta = await _mcp_request(
            "tools/call",
            {"name": "reservar_sala", "arguments": arguments},
            traceparent,
            nome="reservar_sala",
        )
    except FalhaMCP as exc:
        _falhar(task, str(exc))
        return

    erro = _erro_mcp(resposta)
    if erro is not None:
        _falhar(task, erro)
        return

    resultado = resposta.get("result") or {}
    if not isinstance(resultado, dict):
        _falhar(task, "Resultado invalido do servidor MCP")
        return
    if resultado.get("resultType") == "input_required":
        try:
            _guardar_input_required(task, resultado, arguments)
        except FalhaMCP as exc:
            _falhar(task, str(exc))
        return
    if resultado.get("isError"):
        _falhar(task, _texto_resultado(resultado) or "Erro na execucao da tool")
        return
    _concluir(task, resultado)


async def _processar_retomada(
    task: Task, escolha: str, traceparent: str | None
) -> None:
    if (
        task.request_state is None
        or task.input_key is None
        or task.arguments is None
    ):
        raise ErroA2A(-32602, "Task nao possui input pendente valido")

    if escolha == "recusar":
        input_responses = {task.input_key: {"action": "decline"}}
    else:
        if escolha not in task.alternatives:
            _definir_status(
                task, TASK_INPUT_REQUIRED, _texto_alternativas(task.alternatives)
            )
            return
        input_responses = {
            task.input_key: {
                "action": "accept",
                "content": {"sala": escolha},
            }
        }

    # Retomada valida: a Task sai de INPUT_REQUIRED e volta a WORKING antes do
    # retry MCP, como qualquer outra transicao nao terminal.
    task.state = TASK_WORKING
    task.status_message = None

    params = {
        "name": "reservar_sala",
        "arguments": task.arguments,
        "inputResponses": input_responses,
        "requestState": task.request_state,
    }
    try:
        resposta = await _mcp_request(
            "tools/call", params, traceparent, nome="reservar_sala"
        )
    except FalhaMCP as exc:
        _falhar(task, str(exc))
        return

    erro = _erro_mcp(resposta)
    if erro is not None:
        _falhar(task, erro)
        return

    resultado = resposta.get("result") or {}
    if not isinstance(resultado, dict):
        _falhar(task, "Resultado invalido do servidor MCP")
        return
    if resultado.get("resultType") == "input_required":
        try:
            _guardar_input_required(task, resultado, task.arguments)
        except FalhaMCP as exc:
            _falhar(task, str(exc))
        return
    if resultado.get("isError"):
        _falhar(task, _texto_resultado(resultado) or "Erro na execucao da tool")
        return

    if escolha == "recusar":
        task.artifacts = []
        _definir_status(task, TASK_CANCELED, "Reserva recusada.")
        _limpar_estado_pausado(task)
        return

    _concluir(task, resultado)


async def _send_message(
    params: dict[str, Any], traceparent: str | None
) -> Task:
    mensagem = params.get("message")
    if not isinstance(mensagem, dict):
        raise ErroA2A(-32602, "SendMessage exige params.message")

    texto = _texto_da_mensagem(mensagem)
    task_id = mensagem.get("taskId")

    if isinstance(task_id, str) and task_id:
        task = TASKS.get(task_id)
        if task is None:
            raise ErroA2A(-32602, f"Task nao encontrada: {task_id}")
        if task.state in ESTADOS_TERMINAIS:
            raise ErroA2A(
                -32602,
                f"Task {task_id} esta em estado terminal {task.state}",
            )
        if task.state != TASK_INPUT_REQUIRED:
            raise ErroA2A(
                -32602,
                f"Task {task_id} nao esta aguardando input",
            )
        casamento = PADRAO_ESCOLHA.fullmatch(texto)
        if casamento is None:
            raise ErroA2A(
                -32602,
                "Continuacao invalida: use escolha=<sala> ou escolha=recusar",
            )
        task.history.append(_mensagem_usuario(mensagem))
        await _processar_retomada(task, casamento.group("escolha"), traceparent)
        return task

    task = Task(id=_novo_task_id(), context_id=_novo_context_id())
    task.history.append(_mensagem_usuario(mensagem))
    TASKS[task.id] = task

    casamento = PADRAO_RESERVA.fullmatch(texto)
    if casamento is None:
        task.state = TASK_WORKING
        _falhar(
            task,
            "Pedido invalido: use reservar sala=<id> inicio=<iso> "
            "fim=<iso> responsavel=<nome>",
        )
        return task

    arguments = {
        "sala": casamento.group("sala"),
        "inicio": casamento.group("inicio"),
        "fim": casamento.group("fim"),
        "responsavel": casamento.group("responsavel"),
    }
    await _processar_nova_task(task, arguments, traceparent)
    return task


def _get_task(params: dict[str, Any]) -> Task:
    task_id = params.get("id")
    if not isinstance(task_id, str) or not task_id:
        raise ErroA2A(-32602, "GetTask exige params.id")
    task = TASKS.get(task_id)
    if task is None:
        raise ErroA2A(-32602, f"Task nao encontrada: {task_id}")
    return task


# ---------------------------------------------------------------------------
# Agent Card e servidor A2A.
# ---------------------------------------------------------------------------

AGENT_CARD: dict[str, Any] = {
    "name": "Central de Salas",
    "description": "Reserva salas de reuniao da Hill Valley Tech.",
    "provider": {
        "organization": "Hill Valley Tech",
        "url": "https://hillvalley.example",
    },
    "version": "1.0.0",
    "supportedInterfaces": [
        {
            "url": A2A_URL,
            "protocolBinding": "JSONRPC",
            "protocolVersion": "1.0",
        }
    ],
    "capabilities": {
        "streaming": False,
        "pushNotifications": False,
        "extendedAgentCard": False,
    },
    "defaultInputModes": ["text/plain"],
    "defaultOutputModes": ["text/plain"],
    "skills": [
        {
            "id": "reservar-sala",
            "name": "Reservar sala",
            "description": (
                "Reserva uma sala em um intervalo. Se houver conflito, "
                "pergunta qual alternativa usar."
            ),
            "tags": ["salas", "agenda"],
            "inputModes": ["text/plain"],
            "outputModes": ["text/plain"],
            "examples": [
                "reservar sala=sala-garagem inicio=2026-11-03T14:00:00-03:00 "
                "fim=2026-11-03T15:00:00-03:00 responsavel=Marty"
            ],
        }
    ],
}


app = FastAPI(title="Agente Central de Salas", version="1.0.0")


def _resposta_resultado(identificador: Any, resultado: dict[str, Any]) -> JSONResponse:
    return JSONResponse(
        {"jsonrpc": "2.0", "id": identificador, "result": resultado}
    )


def _resposta_erro(
    identificador: Any, codigo: int, mensagem: str
) -> JSONResponse:
    return JSONResponse(
        {
            "jsonrpc": "2.0",
            "id": identificador,
            "error": {"code": codigo, "message": mensagem},
        }
    )


@app.get("/.well-known/agent-card.json")
async def agent_card() -> JSONResponse:
    return JSONResponse(AGENT_CARD)


@app.post("/a2a")
async def a2a(request: Request) -> JSONResponse:
    traceparent = request.headers.get("traceparent")
    try:
        payload = await request.json()
    except Exception:
        return _resposta_erro(None, -32700, "Parse error")
    if not isinstance(payload, dict):
        return _resposta_erro(None, -32600, "Invalid Request")

    identificador = payload.get("id")
    if payload.get("jsonrpc") != "2.0":
        return _resposta_erro(identificador, -32600, "Invalid Request")

    metodo = payload.get("method")
    params = payload.get("params")
    if not isinstance(params, dict):
        params = {}

    try:
        if metodo == "SendMessage":
            task = await _send_message(params, traceparent)
            return _resposta_resultado(identificador, {"task": task.snapshot()})
        if metodo == "GetTask":
            task = _get_task(params)
            return _resposta_resultado(identificador, {"task": task.snapshot()})
        raise ErroA2A(-32601, "Method not found")
    except ErroA2A as exc:
        return _resposta_erro(identificador, exc.codigo, exc.mensagem)
    except Exception as exc:  # resposta JSON-RPC, nunca um 500 HTML do FastAPI
        print(f"[a2a] erro interno: {exc!r}", file=sys.stderr, flush=True)
        return _resposta_erro(identificador, -32603, "Internal error")


def main() -> None:
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=PORTA, log_level="info")


if __name__ == "__main__":
    main()
