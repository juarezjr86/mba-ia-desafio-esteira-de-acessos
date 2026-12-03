"""Modelos Pydantic usados pelo agente, workflow e API."""

from typing import Any, Literal

from pydantic import BaseModel, Field


class PedidoExtraido(BaseModel):
    """Estrutura extraída pelo agente a partir do texto livre do RH."""

    tipo: Literal["admissao", "desligamento"] | None = None
    pessoa: str | None = None
    time: str | None = None
    cargo: str | None = None
    nivel: str | None = None
    pergunta_rh: str | None = None


class AbrirPedidoRequest(BaseModel):
    """Corpo de POST /pedidos."""

    texto: str = Field(min_length=1)


class ResponderPendenciaRequest(BaseModel):
    """Corpo de POST /pedidos/{pedido_id}/respostas."""

    pendencia_id: str = Field(min_length=1)
    resposta: dict[str, Any]
