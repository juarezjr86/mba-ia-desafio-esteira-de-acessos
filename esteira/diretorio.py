"""Cliente MCP para consulta ao diretório da Nimbus (nunca lê JSON direto)."""

import json
from typing import Any

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

from esteira.config import NIMBUS_DIRETORIO_MCP_URL


async def _chamar_ferramenta(nome: str, argumentos: dict[str, Any] | None = None) -> dict[str, Any]:
    async with streamablehttp_client(NIMBUS_DIRETORIO_MCP_URL) as (read_stream, write_stream, _):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            resultado = await session.call_tool(nome, argumentos or {})
            for item in resultado.content:
                texto = getattr(item, "text", None)
                if texto:
                    return json.loads(texto)
    return {}


async def listar_times() -> list[dict[str, Any]]:
    resp = await _chamar_ferramenta("listar_times")
    return resp.get("times", [])


async def consultar_time(nome_ou_id: str) -> dict[str, Any]:
    return await _chamar_ferramenta("consultar_time", {"nome_ou_id": nome_ou_id})


async def listar_cargos() -> dict[str, Any]:
    return await _chamar_ferramenta("listar_cargos")


async def consultar_colaborador(nome_ou_email: str) -> dict[str, Any]:
    return await _chamar_ferramenta("consultar_colaborador", {"nome_ou_email": nome_ou_email})
