"""Persistência de pedidos e trilha de auditoria em SQLite + Plugin ADK."""

import json
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Any

from google.adk.plugins import BasePlugin

from esteira.config import ESTEIRA_DB_PATH


def _agora_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def _conectar() -> sqlite3.Connection:
    caminho = Path(ESTEIRA_DB_PATH)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(caminho, timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    return conn


def inicializar_db() -> None:
    """Cria as tabelas de pedidos e trilha se não existirem."""
    with closing(_conectar()) as conn:
        with conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pedidos (
                    pedido_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    situacao TEXT NOT NULL,
                    pendencia_json TEXT,
                    pedido_json TEXT,
                    acessos_json TEXT NOT NULL,
                    criado_em TEXT NOT NULL,
                    atualizado_em TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS trilha (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pedido_id TEXT NOT NULL,
                    horario TEXT NOT NULL,
                    etapa TEXT NOT NULL,
                    detalhe_json TEXT NOT NULL
                )
                """
            )


def salvar_pedido(
    *,
    pedido_id: str,
    session_id: str,
    situacao: str,
    pendencia: dict[str, Any] | None,
    pedido: dict[str, Any] | None,
    acessos: dict[str, Any],
) -> None:
    """Insere ou atualiza o estado consolidado de um pedido."""
    agora = _agora_iso()
    with closing(_conectar()) as conn:
        with conn:
            conn.execute(
                """
                INSERT INTO pedidos (
                    pedido_id, session_id, situacao, pendencia_json, pedido_json, acessos_json, criado_em, atualizado_em
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(pedido_id) DO UPDATE SET
                    situacao = excluded.situacao,
                    pendencia_json = excluded.pendencia_json,
                    pedido_json = excluded.pedido_json,
                    acessos_json = excluded.acessos_json,
                    atualizado_em = excluded.atualizado_em
                """,
                (
                    pedido_id,
                    session_id,
                    situacao,
                    json.dumps(pendencia, ensure_ascii=False) if pendencia is not None else None,
                    json.dumps(pedido, ensure_ascii=False) if pedido is not None else None,
                    json.dumps(acessos, ensure_ascii=False),
                    agora,
                    agora,
                ),
            )


def obter_pedido(pedido_id: str) -> dict[str, Any] | None:
    """Recupera um pedido pelo ID."""
    with closing(_conectar()) as conn:
        row = conn.execute("SELECT * FROM pedidos WHERE pedido_id = ?", (pedido_id,)).fetchone()
    if row is None:
        return None
    return {
        "pedido_id": row["pedido_id"],
        "session_id": row["session_id"],
        "situacao": row["situacao"],
        "pendencia": json.loads(row["pendencia_json"]) if row["pendencia_json"] else None,
        "pedido": json.loads(row["pedido_json"]) if row["pedido_json"] else None,
        "acessos": json.loads(row["acessos_json"]),
    }


def registrar_evento_trilha(pedido_id: str, etapa: str, detalhe: Any) -> None:
    """Registra um evento cronológico na trilha de auditoria do pedido."""
    if not pedido_id:
        return
    with closing(_conectar()) as conn:
        with conn:
            conn.execute(
                "INSERT INTO trilha (pedido_id, horario, etapa, detalhe_json) VALUES (?, ?, ?, ?)",
                (
                    pedido_id,
                    _agora_iso(),
                    etapa,
                    json.dumps(detalhe, ensure_ascii=False, default=str),
                ),
            )


def obter_trilha(pedido_id: str) -> list[dict[str, Any]]:
    """Retorna a trilha ordenada de um pedido."""
    with closing(_conectar()) as conn:
        rows = conn.execute(
            "SELECT horario, etapa, detalhe_json FROM trilha WHERE pedido_id = ? ORDER BY id ASC",
            (pedido_id,),
        ).fetchall()
    return [
        {
            "horario": r["horario"],
            "etapa": r["etapa"],
            "detalhe": json.loads(r["detalhe_json"]),
        }
        for r in rows
    ]


class AuditoriaPlugin(BasePlugin):
    """Plugin ADK que registra chamadas de ferramentas na trilha de auditoria."""

    def __init__(self) -> None:
        super().__init__(name="auditoria_nimbus")

    async def after_tool_callback(
        self,
        *,
        tool: Any,
        tool_args: dict[str, Any],
        tool_context: Any,
        result: dict[str, Any],
    ) -> dict[str, Any] | None:
        pedido_id = getattr(tool_context, "state", {}).get("pedido_id")
        if pedido_id:
            registrar_evento_trilha(
                pedido_id,
                "ferramenta_adk",
                {
                    "ferramenta": getattr(tool, "name", str(tool)),
                    "argumentos": tool_args,
                    "resultado": result,
                },
            )
        return None
