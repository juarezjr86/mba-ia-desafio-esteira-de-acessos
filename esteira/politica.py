"""Cálculo determinístico de e-mail e acessos a partir de dados/politica.json."""

import json
import unicodedata
from typing import Any

from esteira.config import CAMINHO_POLITICA


def _normalizar_token(texto: str) -> str:
    decomposto = unicodedata.normalize("NFKD", texto.strip().casefold())
    sem_acentos = "".join(c for c in decomposto if not unicodedata.combining(c))
    return "".join(c for c in sem_acentos if c.isalnum())


def gerar_email(nome_completo: str) -> str:
    """Gera o e-mail corporativo no padrão primeiro.ultimo@nimbus.dev."""
    partes = [p for p in nome_completo.strip().split() if _normalizar_token(p)]
    if not partes:
        raise ValueError("Nome da pessoa vazio")
    primeiro = _normalizar_token(partes[0])
    ultimo = _normalizar_token(partes[-1])
    if len(partes) == 1:
        return f"{primeiro}@nimbus.dev"
    return f"{primeiro}.{ultimo}@nimbus.dev"


def carregar_politica() -> dict[str, Any]:
    """Lê dados/politica.json."""
    with CAMINHO_POLITICA.open("r", encoding="utf-8") as f:
        return json.load(f)


def _dedup(itens: list[str]) -> list[str]:
    return list(dict.fromkeys(itens))


def calcular_acessos_admissao(time_id: str, nivel: str) -> dict[str, Any]:
    """Calcula acessos não sensíveis e sensíveis somando todos + por_time + por_nivel."""
    politica = carregar_politica()
    todos = politica.get("todos", {})
    por_time = politica.get("por_time", {}).get(time_id, {})
    por_nivel = politica.get("por_nivel", {}).get(nivel, {})
    sensiveis_cfg = politica.get("sensiveis", {})

    email = bool(todos.get("email") or por_time.get("email") or por_nivel.get("email"))
    times_gh = _dedup(
        list(todos.get("times_github", []))
        + list(por_time.get("times_github", []))
        + list(por_nivel.get("times_github", []))
    )
    canais = _dedup(
        list(todos.get("canais", []))
        + list(por_time.get("canais", []))
        + list(por_nivel.get("canais", []))
    )
    papeis = _dedup(
        list(todos.get("papeis_nuvem", []))
        + list(por_time.get("papeis_nuvem", []))
        + list(por_nivel.get("papeis_nuvem", []))
    )

    sens_gh = set(sensiveis_cfg.get("times_github", []))
    sens_canais = set(sensiveis_cfg.get("canais", []))
    sens_papeis = set(sensiveis_cfg.get("papeis_nuvem", []))

    return {
        "nao_sensiveis": {
            "email": email,
            "times_github": [t for t in times_gh if t not in sens_gh],
            "canais": [c for c in canais if c not in sens_canais],
            "papeis_nuvem": [p for p in papeis if p not in sens_papeis],
        },
        "sensiveis": {
            "times_github": [t for t in times_gh if t in sens_gh],
            "canais": [c for c in canais if c in sens_canais],
            "papeis_nuvem": [p for p in papeis if p in sens_papeis],
        },
    }


def listar_todos_recursos_politica() -> dict[str, list[str]]:
    """Lista todos os times do GitHub e canais de chat previstos na política."""
    politica = carregar_politica()
    times_gh: list[str] = []
    canais: list[str] = []

    blocos = [politica.get("todos", {}), politica.get("sensiveis", {})]
    blocos.extend(politica.get("por_time", {}).values())
    blocos.extend(politica.get("por_nivel", {}).values())

    for bloco in blocos:
        times_gh.extend(bloco.get("times_github", []))
        canais.extend(bloco.get("canais", []))

    return {
        "times_github": _dedup(times_gh),
        "canais": _dedup(canais),
    }
