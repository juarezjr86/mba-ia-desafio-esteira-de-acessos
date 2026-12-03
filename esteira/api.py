"""API FastAPI da esteira de acessos da Nimbus (http://localhost:8000)."""

import asyncio
import uuid
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException
from google.adk.runners import Runner
from google.adk.sessions.sqlite_session_service import SqliteSessionService
from google.adk.workflow.utils._workflow_hitl_utils import (
    create_request_input_response,
    has_request_input_function_call,
)
from google.genai import types

from esteira.auditoria import (
    AuditoriaPlugin,
    inicializar_db,
    obter_pedido,
    obter_trilha,
    registrar_evento_trilha,
    salvar_pedido,
)
from esteira.config import ESTEIRA_DB_PATH
from esteira.modelos import AbrirPedidoRequest, ResponderPendenciaRequest
from esteira.workflow import criar_workflow

APP_NAME = "esteira_nimbus"
USER_ID = "rh"

_session_service: SqliteSessionService | None = None
_runner: Runner | None = None
_locks_pedidos: dict[str, asyncio.Lock] = {}


def _get_lock(pedido_id: str) -> asyncio.Lock:
    lock = _locks_pedidos.get(pedido_id)
    if lock is None:
        lock = asyncio.Lock()
        _locks_pedidos[pedido_id] = lock
    return lock


def _montar_acessos(estado: dict[str, Any]) -> dict[str, list[str]]:
    if estado.get("acessos"):
        return estado["acessos"]
    return {
        "criados": (
            list(estado.get("criados_email", []))
            + list(estado.get("criados_github", []))
            + list(estado.get("criados_chat", []))
            + list(estado.get("criados_nuvem", []))
            + list(estado.get("criados_sensiveis", []))
        ),
        "revogados": (
            list(estado.get("revogados_email", []))
            + list(estado.get("revogados_github", []))
            + list(estado.get("revogados_chat", []))
            + list(estado.get("revogados_nuvem", []))
        ),
    }


def _get_runner() -> tuple[Runner, SqliteSessionService]:
    global _session_service, _runner
    if _runner is None or _session_service is None:
        inicializar_db()
        _session_service = SqliteSessionService(db_path=ESTEIRA_DB_PATH)
        _runner = Runner(
            app_name=APP_NAME,
            node=criar_workflow(),
            session_service=_session_service,
            plugins=[AuditoriaPlugin()],
        )
    return _runner, _session_service


@asynccontextmanager
async def lifespan(_app: FastAPI):
    _get_runner()
    yield


app = FastAPI(
    title="Esteira de Acessos da Nimbus",
    description="API de automação de admissão e desligamento com Google ADK.",
    lifespan=lifespan,
)


def _extrair_pendencia(events: list[Any]) -> dict[str, Any] | None:
    """Extrai a pendência mais recente de um evento adk_request_input."""
    for event in reversed(events):
        if has_request_input_function_call(event) and event.content and event.content.parts:
            for part in event.content.parts:
                fc = getattr(part, "function_call", None)
                if fc and fc.name == "adk_request_input":
                    args = fc.args or {}
                    payload = args.get("payload") or {}
                    pendencia: dict[str, Any] = {
                        "id": fc.id,
                        "tipo": payload.get("tipo", "dado_faltante"),
                        "mensagem": args.get("message") or payload.get("mensagem") or "",
                    }
                    if "gestor" in payload:
                        pendencia["gestor"] = payload["gestor"]
                    if "acessos_sensiveis" in payload:
                        pendencia["acessos_sensiveis"] = payload["acessos_sensiveis"]
                    return pendencia
    return None


def _resposta_contrato(registro: dict[str, Any]) -> dict[str, Any]:
    return {
        "pedido_id": registro["pedido_id"],
        "situacao": registro["situacao"],
        "pendencia": registro["pendencia"],
        "pedido": registro["pedido"],
        "acessos": registro["acessos"],
    }


async def _executar_e_persistir(
    *,
    pedido_id: str,
    session_id: str,
    mensagem: types.Content,
) -> dict[str, Any]:
    runner, session_service = _get_runner()
    eventos: list[Any] = []
    try:
        async for event in runner.run_async(
            user_id=USER_ID,
            session_id=session_id,
            new_message=mensagem,
        ):
            eventos.append(event)
    except Exception as exc:
        registrar_evento_trilha(pedido_id, "erro", {"mensagem": str(exc)})
        sessao = await session_service.get_session(
            app_name=APP_NAME, user_id=USER_ID, session_id=session_id
        )
        estado = sessao.state if sessao else {}
        acessos = _montar_acessos(estado)
        salvar_pedido(
            pedido_id=pedido_id,
            session_id=session_id,
            situacao="falhou",
            pendencia=None,
            pedido=estado.get("pedido"),
            acessos=acessos,
        )
        return _resposta_contrato(obter_pedido(pedido_id))  # type: ignore[arg-type]

    sessao = await session_service.get_session(
        app_name=APP_NAME, user_id=USER_ID, session_id=session_id
    )
    estado = sessao.state if sessao else {}
    pendencia = _extrair_pendencia(eventos)
    situacao = "aguardando_resposta" if pendencia is not None else "concluido"
    acessos = _montar_acessos(estado)

    salvar_pedido(
        pedido_id=pedido_id,
        session_id=session_id,
        situacao=situacao,
        pendencia=pendencia,
        pedido=estado.get("pedido"),
        acessos=acessos,
    )
    return _resposta_contrato(obter_pedido(pedido_id))  # type: ignore[arg-type]


@app.post("/pedidos", status_code=201)
async def abrir_pedido(req: AbrirPedidoRequest) -> dict[str, Any]:
    _, session_service = _get_runner()
    pedido_id = str(uuid.uuid4())
    session_id = pedido_id
    await session_service.create_session(
        app_name=APP_NAME,
        user_id=USER_ID,
        session_id=session_id,
        state={
            "pedido_id": pedido_id,
            "texto_original": req.texto,
            "respostas_rh": [],
        },
    )
    registrar_evento_trilha(pedido_id, "pedido_recebido", {"texto": req.texto})
    mensagem = types.Content(role="user", parts=[types.Part(text=req.texto)])
    return await _executar_e_persistir(
        pedido_id=pedido_id,
        session_id=session_id,
        mensagem=mensagem,
    )


@app.post("/pedidos/{pedido_id}/respostas", status_code=200)
async def responder_pendencia(pedido_id: str, req: ResponderPendenciaRequest) -> dict[str, Any]:
    async with _get_lock(pedido_id):
        registro = obter_pedido(pedido_id)
        if registro is None:
            raise HTTPException(status_code=404, detail="Pedido não encontrado")

        pendencia = registro.get("pendencia")
        if (
            registro.get("situacao") != "aguardando_resposta"
            or pendencia is None
            or pendencia.get("id") != req.pendencia_id
        ):
            raise HTTPException(
                status_code=409,
                detail="Não existe pendência com esse id nesse pedido",
            )

        if pendencia.get("tipo") == "aprovacao" and not isinstance(req.resposta.get("aprovado"), bool):
            raise HTTPException(
                status_code=422,
                detail="Resposta de aprovação deve informar 'aprovado' como booleano",
            )

        parte = create_request_input_response(req.pendencia_id, req.resposta)
        mensagem = types.Content(role="user", parts=[parte])
        return await _executar_e_persistir(
            pedido_id=pedido_id,
            session_id=registro["session_id"],
            mensagem=mensagem,
        )


@app.get("/pedidos/{pedido_id}", status_code=200)
async def consultar_pedido(pedido_id: str) -> dict[str, Any]:
    registro = obter_pedido(pedido_id)
    if registro is None:
        raise HTTPException(status_code=404, detail="Pedido não encontrado")
    return _resposta_contrato(registro)


@app.get("/pedidos/{pedido_id}/trilha", status_code=200)
async def consultar_trilha(pedido_id: str) -> list[dict[str, Any]]:
    registro = obter_pedido(pedido_id)
    if registro is None:
        raise HTTPException(status_code=404, detail="Pedido não encontrado")
    return obter_trilha(pedido_id)


def main() -> None:
    print("Esteira de Acessos da Nimbus em http://localhost:8000")
    uvicorn.run(app, host="127.0.0.1", port=8000)


if __name__ == "__main__":
    main()
