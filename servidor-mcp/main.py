"""Servidor MCP da central de salas.

Transporte Streamable HTTP stateless no endpoint /mcp (porta 7301), protocolo
2026-07-28, com as tools de consulta/reserva de salas, o resource da politica
de uso e o ciclo MRTR da reserva (input_required + requestState). O SDK do MCP
cuida da validacao do envelope por request (headers MCP-Protocol-Version,
Mcp-Method e Mcp-Name, alem dos campos obrigatorios de _meta) e da protecao do
requestState; este modulo cuida do dominio e do log em stderr.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import os
import sys
import time as tempo
from contextlib import asynccontextmanager
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Awaitable, Callable

from fastapi import FastAPI
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.request_state import InvalidRequestState, RequestStateSecurity
from mcp.shared.exceptions import MCPError
from mcp.shared.inbound import decode_header_value
from mcp_types import MISSING_REQUIRED_CLIENT_CAPABILITY, InputRequiredResult
from pydantic import BaseModel
from starlette.routing import Route

RAIZ = Path(__file__).resolve().parent.parent
DADOS = RAIZ / "dados"

PORTA = 7301
FUSO_SAO_PAULO = timezone(timedelta(hours=-3))
JANELA_INICIO = time(8, 0)
JANELA_FIM = time(20, 0)
DURACAO_MAXIMA = timedelta(hours=2)

ERRO_SALA = "Sala inexistente: {sala}"
ERRO_JANELA = "Fora da janela de uso: a politica permite reservas entre 08:00 e 20:00"
ERRO_DURACAO = "Duracao acima do limite: a politica permite no maximo 2 horas"
ERRO_INTERVALO = "Intervalo invalido: fim deve ser posterior a inicio"
ERRO_SEM_ALTERNATIVA = "Sem alternativas disponiveis no intervalo"

REQUEST_STATE_TTL = 900
CHAVE_ELICITACAO = "__main__:escolha_de_sala"
MENSAGEM_ELICITACAO = (
    "A sala pedida esta ocupada nesse intervalo. Escolha uma alternativa."
)

# ---------------------------------------------------------------------------
# Modelos que tambem definem os schemas de saida publicados em tools/list.
# A ordem dos campos acompanha os exemplos de wire.
# ---------------------------------------------------------------------------


class SalaOut(BaseModel):
    id: str
    nome: str
    capacidade: int
    recursos: list[str]


class ListaDeSalas(BaseModel):
    salas: list[SalaOut]


class ConflitoOut(BaseModel):
    id: str
    inicio: str
    fim: str
    responsavel: str


class Disponibilidade(BaseModel):
    sala: str
    livre: bool
    conflitos: list[ConflitoOut]


class ReservaOut(BaseModel):
    reserva: str | None = None
    reservado: bool = True
    sala: str | None = None
    inicio: str | None = None
    fim: str | None = None
    responsavel: str | None = None
    politica: str | None = None
    motivo: str | None = None


# ---------------------------------------------------------------------------
# Dados de dominio (carregados no boot; reservas vivem em memoria no processo).
# ---------------------------------------------------------------------------


def _ler_json(nome: str) -> Any:
    return json.loads((DADOS / nome).read_text(encoding="utf-8"))


SALAS: list[dict[str, Any]] = _ler_json("salas.json")
SALAS_POR_ID = {sala["id"]: sala for sala in SALAS}
RESERVAS: list[dict[str, str]] = _ler_json("reservas.json")


def _politica_texto() -> str:
    # read_text usa newline universal: o conteudo chega em LF, como no wire.
    return (DADOS / "politica-de-uso.md").read_text(encoding="utf-8")


def _versao_politica() -> str:
    primeira_linha = _politica_texto().splitlines()[0]
    chave, _, valor = primeira_linha.partition(":")
    if chave.strip() == "versao" and valor.strip():
        return valor.strip()
    raise RuntimeError("dados/politica-de-uso.md nao declara a versao na primeira linha")


def _parse_instante(valor: str) -> datetime:
    texto = valor.strip()
    if texto.endswith(("Z", "z")):
        texto = texto[:-1] + "+00:00"
    try:
        instante = datetime.fromisoformat(texto)
    except ValueError as exc:
        raise ToolError("Intervalo invalido: datas devem estar no formato ISO 8601") from exc
    if instante.tzinfo is None:
        instante = instante.replace(tzinfo=FUSO_SAO_PAULO)
    return instante


def _validar_pedido(sala: str, inicio: str, fim: str) -> tuple[datetime, datetime]:
    """Valida sala e politica, na ordem que preserva as mensagens exatas."""
    if sala not in SALAS_POR_ID:
        raise ToolError(ERRO_SALA.format(sala=sala))

    inicio_dt = _parse_instante(inicio)
    fim_dt = _parse_instante(fim)

    if fim_dt <= inicio_dt:
        raise ToolError(ERRO_INTERVALO)

    inicio_local = inicio_dt.astimezone(FUSO_SAO_PAULO)
    fim_local = fim_dt.astimezone(FUSO_SAO_PAULO)
    if not (JANELA_INICIO <= inicio_local.time() <= JANELA_FIM and JANELA_INICIO <= fim_local.time() <= JANELA_FIM):
        raise ToolError(ERRO_JANELA)

    if fim_dt - inicio_dt > DURACAO_MAXIMA:
        raise ToolError(ERRO_DURACAO)

    return inicio_dt, fim_dt


def _conflitos(sala: str, inicio_dt: datetime, fim_dt: datetime) -> list[dict[str, str]]:
    conflitos: list[dict[str, str]] = []
    for reserva in RESERVAS:
        if reserva["sala"] != sala:
            continue
        try:
            reserva_inicio = _parse_instante(reserva["inicio"])
            reserva_fim = _parse_instante(reserva["fim"])
        except ToolError:
            continue
        if inicio_dt < reserva_fim and fim_dt > reserva_inicio:
            conflitos.append(reserva)
    return conflitos


def _alternativas(sala: str, inicio_dt: datetime, fim_dt: datetime) -> list[dict[str, Any]]:
    pedida = SALAS_POR_ID[sala]
    livres = [
        candidata
        for candidata in SALAS
        if candidata["id"] != sala
        and candidata["capacidade"] >= pedida["capacidade"]
        and not _conflitos(candidata["id"], inicio_dt, fim_dt)
    ]
    livres.sort(key=lambda candidata: (candidata["capacidade"], candidata["id"]))
    return livres[:3]


def _proxima_reserva_id() -> str:
    maior = 0
    for reserva in RESERVAS:
        prefixo, _, numero = reserva["id"].partition("-")
        if prefixo == "res" and numero.isdigit():
            maior = max(maior, int(numero))
    return f"res-{maior + 1:04d}"


# ---------------------------------------------------------------------------
# requestState: HMAC-SHA256 com segredo compartilhado e TTL de 15 minutos.
# ---------------------------------------------------------------------------


def _b64u(dados: bytes) -> str:
    return base64.urlsafe_b64encode(dados).decode("ascii").rstrip("=")


def _b64u_decode(texto: str) -> bytes:
    try:
        bruto = base64.urlsafe_b64decode(texto + "=" * (-len(texto) % 4))
    except (ValueError, binascii.Error) as exc:
        raise ValueError("base64url invalido") from exc
    if _b64u(bruto) != texto:
        raise ValueError("base64url nao canonico")
    return bruto


class _HmacRequestStateCodec:
    """Assina o requestState com HMAC-SHA256 usando REQUEST_STATE_SECRET."""

    _PREFIXO = "hmac-sha256-v1"

    def __init__(self, segredo: bytes) -> None:
        if len(segredo) < 32:
            raise ValueError("REQUEST_STATE_SECRET deve ter no minimo 32 bytes")
        self._segredo = segredo

    def _assinar(self, corpo: str) -> bytes:
        mensagem = f"{self._PREFIXO}.{corpo}".encode("ascii")
        return hmac.new(self._segredo, mensagem, hashlib.sha256).digest()

    def seal(self, payload: bytes) -> str:
        corpo = _b64u(payload)
        assinatura = _b64u(self._assinar(corpo))
        return f"{self._PREFIXO}.{corpo}.{assinatura}"

    def unseal(self, token: str) -> bytes:
        partes = token.split(".")
        if len(partes) != 3 or partes[0] != self._PREFIXO:
            raise InvalidRequestState("malformed")
        corpo, assinatura = partes[1], partes[2]
        try:
            recebida = _b64u_decode(assinatura)
        except ValueError as exc:
            raise InvalidRequestState("malformed") from exc
        if not hmac.compare_digest(recebida, self._assinar(corpo)):
            raise InvalidRequestState("signature")
        try:
            return _b64u_decode(corpo)
        except ValueError as exc:
            raise InvalidRequestState("malformed") from exc


def _segredo_request_state() -> bytes:
    bruto = os.environ.get("REQUEST_STATE_SECRET")
    if not bruto:
        raise RuntimeError(
            "REQUEST_STATE_SECRET nao definido. Gere uma chave com "
            'python -c "import secrets; print(secrets.token_hex(32))" '
            "e exporte antes de subir o servidor."
        )
    segredo = bruto.encode("utf-8")
    if len(segredo) < 32:
        raise RuntimeError("REQUEST_STATE_SECRET deve ter no minimo 32 bytes")
    return segredo


def _erro_request_state() -> MCPError:
    return MCPError(
        code=-32602,
        message="Invalid or expired requestState",
        data={"reason": "invalid_request_state"},
    )


def _montar_request_state(
    sala: str, inicio: str, fim: str, responsavel: str, alternativas: list[str]
) -> str:
    estado = {
        "v": 1,
        "chave": CHAVE_ELICITACAO,
        "sala": sala,
        "inicio": inicio,
        "fim": fim,
        "responsavel": responsavel,
        "alternativas": alternativas,
        "exp": int(tempo.time()) + REQUEST_STATE_TTL,
    }
    return json.dumps(estado, separators=(",", ":"), ensure_ascii=False)


def _abrir_request_state(token: str) -> dict[str, Any]:
    try:
        estado = json.loads(token)
    except (TypeError, ValueError) as exc:
        raise _erro_request_state() from exc
    if not isinstance(estado, dict) or estado.get("v") != 1:
        raise _erro_request_state()
    if estado.get("chave") != CHAVE_ELICITACAO:
        raise _erro_request_state()
    expira_em = estado.get("exp")
    if not isinstance(expira_em, int) or tempo.time() >= expira_em:
        raise _erro_request_state()
    for campo in ("sala", "inicio", "fim", "responsavel"):
        if not isinstance(estado.get(campo), str):
            raise _erro_request_state()
    alternativas = estado.get("alternativas")
    if (
        not isinstance(alternativas, list)
        or not alternativas
        or not all(isinstance(item, str) for item in alternativas)
    ):
        raise _erro_request_state()
    return estado


def _conferir_argumentos(
    estado: dict[str, Any], sala: str, inicio: str, fim: str, responsavel: str
) -> None:
    selados = (
        estado["sala"],
        estado["inicio"],
        estado["fim"],
        estado["responsavel"],
    )
    if selados != (sala, inicio, fim, responsavel):
        raise _erro_request_state()


def _tem_capability_elicitation_form(ctx: Context) -> bool:
    capabilities = ctx.client_capabilities
    elicitation = capabilities.elicitation if capabilities is not None else None
    return elicitation is not None and elicitation.form is not None


def _erro_capability() -> MCPError:
    return MCPError(
        code=MISSING_REQUIRED_CLIENT_CAPABILITY,
        message=(
            "Client did not declare the form elicitation capability "
            f"required by resolver {CHAVE_ELICITACAO!r}"
        ),
        data={"requiredCapabilities": {"elicitation": {"form": {}}}},
    )


def _pedido_elicitation(alternativas: list[str]) -> dict[str, Any]:
    return {
        CHAVE_ELICITACAO: {
            "method": "elicitation/create",
            "params": {
                "message": MENSAGEM_ELICITACAO,
                "mode": "form",
                "requestedSchema": {
                    "type": "object",
                    "properties": {
                        "sala": {
                            "type": "string",
                            "title": "Sala",
                            "description": "Sala alternativa escolhida",
                            "enum": alternativas,
                        }
                    },
                    "required": ["sala"],
                },
            },
        }
    }


def _campo(resposta: Any, nome: str) -> Any:
    if isinstance(resposta, dict):
        return resposta.get(nome)
    return getattr(resposta, nome, None)


def _criar_reserva(
    sala: str, inicio: str, fim: str, responsavel: str
) -> ReservaOut:
    reserva = {
        "id": _proxima_reserva_id(),
        "sala": sala,
        "inicio": inicio,
        "fim": fim,
        "responsavel": responsavel,
    }
    RESERVAS.append(reserva)
    return ReservaOut(
        reserva=reserva["id"],
        reservado=True,
        sala=sala,
        inicio=inicio,
        fim=fim,
        responsavel=responsavel,
        politica=_versao_politica(),
        motivo=None,
    )


def _retomar_reserva(
    sala: str,
    inicio: str,
    fim: str,
    responsavel: str,
    ctx: Context,
) -> ReservaOut:
    if ctx.request_state is None or ctx.input_responses is None:
        raise _erro_request_state()

    # O RequestStateBoundary do SDK ja verificou o envelope externo
    # (assinatura HMAC e expiracao) antes de chamar a tool; aqui o token ja
    # chegou em texto claro e validamos os dados selados do dominio.
    estado = _abrir_request_state(ctx.request_state)
    _conferir_argumentos(estado, sala, inicio, fim, responsavel)

    resposta = ctx.input_responses.get(CHAVE_ELICITACAO)
    if resposta is None:
        raise _erro_request_state()

    acao = _campo(resposta, "action")
    if acao in ("decline", "cancel"):
        return ReservaOut(
            reserva=None,
            reservado=False,
            sala=None,
            inicio=None,
            fim=None,
            responsavel=None,
            politica=None,
            motivo="recusado" if acao == "decline" else "cancelado",
        )

    if acao != "accept":
        raise _erro_request_state()

    conteudo = _campo(resposta, "content")
    if not isinstance(conteudo, dict):
        raise ToolError("Escolha invalida: conteudo da elicitacao ausente")
    escolhida = conteudo.get("sala")
    if not isinstance(escolhida, str) or escolhida not in estado["alternativas"]:
        raise ToolError("Escolha invalida: sala deve ser uma das alternativas")

    inicio_dt, fim_dt = _validar_pedido(
        escolhida, estado["inicio"], estado["fim"]
    )
    if _conflitos(escolhida, inicio_dt, fim_dt):
        raise ToolError("Sala escolhida nao esta mais disponivel no intervalo")

    return _criar_reserva(
        escolhida,
        estado["inicio"],
        estado["fim"],
        estado["responsavel"],
    )


# ---------------------------------------------------------------------------
# Servidor MCP.
# ---------------------------------------------------------------------------

mcp = MCPServer(
    name="central-de-salas",
    version="1.0.0",
    instructions="Consulta e reserva de salas da Hill Valley Tech.",
    log_level="WARNING",
    request_state_security=RequestStateSecurity(
        codec=_HmacRequestStateCodec(_segredo_request_state()),
        ttl=REQUEST_STATE_TTL,
    ),
)


@mcp.tool(
    name="listar_salas",
    description="Lista todas as salas com capacidade e recursos.",
)
def listar_salas() -> ListaDeSalas:
    return ListaDeSalas(salas=[SalaOut(**sala) for sala in SALAS])


@mcp.tool(
    name="consultar_disponibilidade",
    description="Diz se uma sala esta livre no intervalo, e quais reservas conflitam.",
)
def consultar_disponibilidade(sala: str, inicio: str, fim: str) -> Disponibilidade:
    inicio_dt, fim_dt = _validar_pedido(sala, inicio, fim)
    conflitos = _conflitos(sala, inicio_dt, fim_dt)
    return Disponibilidade(
        sala=sala,
        livre=not conflitos,
        conflitos=[ConflitoOut(**conflito) for conflito in conflitos],
    )


@mcp.tool(
    name="reservar_sala",
    description="Reserva uma sala. Se o intervalo estiver ocupado, pergunta qual alternativa usar.",
)
def reservar_sala(
    sala: str,
    inicio: str,
    fim: str,
    responsavel: str,
    ctx: Context,
) -> ReservaOut | InputRequiredResult:
    if ctx.request_state is not None or ctx.input_responses is not None:
        return _retomar_reserva(sala, inicio, fim, responsavel, ctx)

    inicio_dt, fim_dt = _validar_pedido(sala, inicio, fim)
    if not _conflitos(sala, inicio_dt, fim_dt):
        return _criar_reserva(sala, inicio, fim, responsavel)

    alternativas = [
        alternativa["id"]
        for alternativa in _alternativas(sala, inicio_dt, fim_dt)
    ]
    if not alternativas:
        raise ToolError(ERRO_SEM_ALTERNATIVA)

    # A capability so e exigida quando existe uma elicitation para enviar; sem
    # alternativas o caso e erro de execucao, nao erro de capability.
    if not _tem_capability_elicitation_form(ctx):
        raise _erro_capability()

    return InputRequiredResult(
        input_requests=_pedido_elicitation(alternativas),
        request_state=_montar_request_state(
            sala, inicio, fim, responsavel, alternativas
        ),
    )


@mcp.resource(
    "politica://uso",
    name="politica-de-uso",
    description="Politica de uso das salas.",
    mime_type="text/markdown",
)
def politica_de_uso() -> str:
    return _politica_texto()


# ---------------------------------------------------------------------------
# Log de requests em stderr e montagem do ASGI/FastAPI.
# ---------------------------------------------------------------------------


CAMPOS_META = (
    "io.modelcontextprotocol/protocolVersion",
    "io.modelcontextprotocol/clientCapabilities",
)
METODOS_COM_NOME = {
    "tools/call": "name",
    "prompts/get": "name",
    "resources/read": "uri",
}


def _erro_jsonrpc(identificador: Any, codigo: int, mensagem: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": identificador,
        "error": {"code": codigo, "message": mensagem},
    }


def _validar_transporte(
    corpo: Any, cabecalhos: dict[str, str]
) -> dict[str, Any] | None:
    """Valida o envelope stateless antes de entregar o request ao SDK.

    O SDK ja faz essa checagem quando o header aponta para 2026-07-28, mas a
    classificacao dele manda versoes de handshake para o caminho legado. Aqui
    a regra vale para qualquer request, garantindo -32020 em toda divergencia
    entre headers e corpo e -32602 quando o envelope obrigatorio falta.
    """
    if not isinstance(corpo, dict) or "method" not in corpo:
        return None

    identificador = corpo.get("id")
    params = corpo.get("params")
    meta = params.get("_meta") if isinstance(params, dict) else None
    if not isinstance(meta, dict):
        meta = {}

    faltando = [campo for campo in CAMPOS_META if campo not in meta]
    if faltando:
        return _erro_jsonrpc(
            identificador,
            -32602,
            "params._meta is missing the required envelope key(s): "
            + ", ".join(faltando),
        )

    versao_header = cabecalhos.get("mcp-protocol-version")
    if versao_header != meta[CAMPOS_META[0]]:
        return _erro_jsonrpc(
            identificador,
            -32020,
            "mcp-protocol-version header does not match the request "
            "envelope's protocol version",
        )

    if cabecalhos.get("mcp-method") != corpo.get("method"):
        return _erro_jsonrpc(
            identificador,
            -32020,
            "mcp-method header does not match the request body's method",
        )

    chave_nome = METODOS_COM_NOME.get(corpo["method"])
    if chave_nome is not None and isinstance(params, dict):
        valor_corpo = params.get(chave_nome)
        if valor_corpo is not None and decode_header_value(
            cabecalhos.get("mcp-name")
        ) != valor_corpo:
            return _erro_jsonrpc(
                identificador,
                -32020,
                f"mcp-name header does not match the request body's "
                f"{chave_nome!r} parameter",
            )

    return None


async def _enviar_json(
    send: Callable[[dict[str, Any]], Awaitable[None]],
    status: int,
    corpo: dict[str, Any],
) -> None:
    payload = json.dumps(corpo, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(payload)).encode("ascii")),
            ],
        }
    )
    await send({"type": "http.response.body", "body": payload})


class _McpRequestMiddleware:
    """Le o corpo uma vez, registra em stderr e valida o transporte."""

    def __init__(self, app: Callable[..., Awaitable[None]]) -> None:
        self.app = app

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        caminho = scope.get("path", "")
        if caminho not in ("/mcp", "/mcp/"):
            await self.app(scope, receive, send)
            return

        mensagens: list[dict[str, Any]] = []
        partes: list[bytes] = []
        if scope.get("method") == "POST":
            while True:
                mensagem = await receive()
                mensagens.append(mensagem)
                if mensagem.get("type") == "http.disconnect":
                    break
                partes.append(mensagem.get("body", b""))
                if not mensagem.get("more_body", False):
                    break

        metodo: Any = None
        identificador: Any = None
        traceparent: Any = None
        try:
            corpo = json.loads(b"".join(partes))
        except (ValueError, TypeError):
            corpo = None
        if isinstance(corpo, dict):
            metodo = corpo.get("method")
            identificador = corpo.get("id")
            params = corpo.get("params")
            if isinstance(params, dict):
                meta = params.get("_meta")
                if isinstance(meta, dict):
                    traceparent = meta.get("traceparent")

        print(
            f"[mcp] method={metodo if metodo is not None else '-'} "
            f"id={identificador if identificador is not None else '-'} "
            f"traceparent={traceparent if traceparent is not None else '-'}",
            file=sys.stderr,
            flush=True,
        )

        cabecalhos = {
            chave.decode("latin-1").lower(): valor.decode("latin-1")
            for chave, valor in scope.get("headers", [])
        }
        erro = _validar_transporte(corpo, cabecalhos)
        if erro is not None:
            await _enviar_json(send, 400, erro)
            return

        indice = 0

        async def receive_replay() -> dict[str, Any]:
            nonlocal indice
            if indice < len(mensagens):
                mensagem = mensagens[indice]
                indice += 1
                return mensagem
            return await receive()

        await self.app(scope, receive_replay, send)


class _AsgiEndpoint:
    """Adapta um ASGI app para uma Route do Starlette/FastAPI."""

    def __init__(self, app: Callable[..., Awaitable[None]]) -> None:
        self.app = app

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        await self.app(scope, receive, send)


# streamable_http_app() inicializa o session manager do SDK. O app Starlette
# devolvido nao e usado diretamente: montamos apenas o handler ASGI em /mcp
# dentro do FastAPI, com o lifespan cuidando do manager.
mcp.streamable_http_app(
    streamable_http_path="/mcp",
    stateless_http=True,
    json_response=True,
)
session_manager = mcp.session_manager


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    async with session_manager.run():
        yield


app = FastAPI(
    title="Central de Salas MCP",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(_McpRequestMiddleware)
app.router.routes.append(
    Route(
        "/mcp",
        endpoint=_AsgiEndpoint(session_manager.handle_request),
        methods=["POST"],
        include_in_schema=False,
    )
)


def main() -> None:
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=PORTA, log_level="info")


if __name__ == "__main__":
    main()
