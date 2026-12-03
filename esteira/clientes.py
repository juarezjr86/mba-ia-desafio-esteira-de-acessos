"""Cliente assíncrono para os quatro sistemas da Nimbus com idempotência e retry."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

from esteira.auditoria import registrar_evento_trilha
from esteira.config import NIMBUS_SISTEMAS_URL

STATUS_TRANSITORIOS = {500, 502, 503, 504}


class ClienteSistemas:
    """Executa chamadas idempotentes e resilientes aos 4 sistemas da Nimbus."""

    def __init__(self, pedido_id: str, base_url: str = NIMBUS_SISTEMAS_URL) -> None:
        self.pedido_id = pedido_id
        self.base_url = base_url.rstrip("/")

    async def _executar_com_retry(
        self,
        sistema: str,
        operacao: str,
        alvo: str,
        coro_fn: Callable[[httpx.AsyncClient], Awaitable[tuple[bool, int, Any]]],
        max_tentativas: int = 8,
        delay_inicial: float = 0.4,
    ) -> dict[str, Any]:
        """Executa uma operação com retry em falhas transitórias (503/504/rede)."""
        delay = delay_inicial
        ultimo_erro: str = ""
        async with httpx.AsyncClient(base_url=self.base_url, timeout=15.0) as client:
            for tentativa in range(1, max_tentativas + 1):
                try:
                    sucesso, status, dados = await coro_fn(client)
                    if sucesso:
                        registrar_evento_trilha(
                            self.pedido_id,
                            "chamada_sistema",
                            {
                                "sistema": sistema,
                                "operacao": operacao,
                                "alvo": alvo,
                                "tentativa": tentativa,
                                "status": status,
                                "resultado": "sucesso",
                                "detalhe": dados,
                            },
                        )
                        return {"status": status, "dados": dados}
                    ultimo_erro = f"HTTP {status}: {dados}"
                    registrar_evento_trilha(
                        self.pedido_id,
                        "chamada_sistema",
                        {
                            "sistema": sistema,
                            "operacao": operacao,
                            "alvo": alvo,
                            "tentativa": tentativa,
                            "status": status,
                            "resultado": "erro_transitorio" if status in STATUS_TRANSITORIOS else "erro_definitivo",
                            "detalhe": dados,
                        },
                    )
                    if status not in STATUS_TRANSITORIOS:
                        raise RuntimeError(f"Erro definitivo em {sistema} ({operacao} {alvo}): {ultimo_erro}")
                except (httpx.TransportError, httpx.TimeoutException) as exc:
                    ultimo_erro = str(exc)
                    registrar_evento_trilha(
                        self.pedido_id,
                        "chamada_sistema",
                        {
                            "sistema": sistema,
                            "operacao": operacao,
                            "alvo": alvo,
                            "tentativa": tentativa,
                            "status": None,
                            "resultado": "erro_rede",
                            "detalhe": ultimo_erro,
                        },
                    )
                if tentativa < max_tentativas:
                    await asyncio.sleep(delay)
                    delay = min(delay * 1.6, 3.0)

        raise RuntimeError(f"Esgotadas {max_tentativas} tentativas em {sistema} ({operacao} {alvo}): {ultimo_erro}")

    # --- Admissão ---

    async def criar_email(self, email: str) -> str:
        async def _op(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
            resp = await client.post("/email/contas", json={"email": email})
            if resp.status_code in (201, 409):
                return True, resp.status_code, resp.json()
            return False, resp.status_code, resp.text

        await self._executar_com_retry("email", "criar_conta", email, _op)
        return f"email:{email}"

    async def adicionar_github(self, time_gh: str, email: str) -> str:
        async def _op(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
            resp = await client.put(f"/github/times/{time_gh}/membros/{email}")
            if resp.status_code == 200:
                return True, resp.status_code, resp.json()
            return False, resp.status_code, resp.text

        await self._executar_com_retry("github", "adicionar_membro", f"{time_gh}:{email}", _op)
        return f"github:{time_gh}"

    async def adicionar_chat(self, canal: str, email: str) -> str:
        chave = f"{self.pedido_id}:{canal}:{email}"

        async def _op(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
            resp = await client.post(
                f"/chat/canais/{canal}/membros",
                json={"email": email},
                headers={"Idempotency-Key": chave},
            )
            if resp.status_code in (200, 201):
                return True, resp.status_code, resp.json()
            return False, resp.status_code, resp.text

        await self._executar_com_retry("chat", "adicionar_membro", f"{canal}:{email}", _op)
        return f"chat:{canal}"

    async def atribuir_papel_nuvem(self, email: str, papel: str) -> str:
        async def _op(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
            # Nuvem não tem Idempotency-Key e duplica no POST; verifica antes de gravar.
            consulta = await client.get("/nuvem/papeis", params={"email": email})
            if consulta.status_code != 200:
                return False, consulta.status_code, consulta.text
            atribuicoes = consulta.json().get("atribuicoes", [])
            if any(a.get("papel") == papel for a in atribuicoes):
                return True, 200, {"ja_existia": True, "email": email, "papel": papel}
            resp = await client.post("/nuvem/papeis", json={"email": email, "papel": papel})
            if resp.status_code == 201:
                return True, resp.status_code, resp.json()
            return False, resp.status_code, resp.text

        await self._executar_com_retry("nuvem", "atribuir_papel", f"{email}:{papel}", _op)
        return f"nuvem:{papel}"

    # --- Desligamento ---

    async def remover_email(self, email: str) -> str | None:
        tentativas = 0

        async def _op(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
            nonlocal tentativas
            tentativas += 1
            resp = await client.delete(f"/email/contas/{email}")
            if resp.status_code in (204, 404):
                return True, resp.status_code, {"removido": resp.status_code == 204}
            return False, resp.status_code, resp.text

        res = await self._executar_com_retry("email", "remover_conta", email, _op)
        return f"email:{email}" if (res["status"] == 204 or tentativas > 1) else None

    async def remover_github(self, time_gh: str, email: str) -> str:
        async def _op(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
            resp = await client.delete(f"/github/times/{time_gh}/membros/{email}")
            if resp.status_code == 204:
                return True, resp.status_code, {"removido": True}
            return False, resp.status_code, resp.text

        await self._executar_com_retry("github", "remover_membro", f"{time_gh}:{email}", _op)
        return f"github:{time_gh}"

    async def remover_chat(self, canal: str, email: str) -> str:
        async def _op(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
            resp = await client.delete(f"/chat/canais/{canal}/membros/{email}")
            if resp.status_code == 204:
                return True, resp.status_code, {"removido": True}
            return False, resp.status_code, resp.text

        await self._executar_com_retry("chat", "remover_membro", f"{canal}:{email}", _op)
        return f"chat:{canal}"

    async def remover_papeis_nuvem(self, email: str) -> list[str]:
        async def _listar(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
            resp = await client.get("/nuvem/papeis", params={"email": email})
            if resp.status_code == 200:
                return True, resp.status_code, resp.json()
            return False, resp.status_code, resp.text

        res_lista = await self._executar_com_retry("nuvem", "listar_atribuicoes", email, _listar)
        atribuicoes = res_lista["dados"].get("atribuicoes", [])

        async def _remover_um(atr: dict[str, Any]) -> str:
            atr_id = atr["id"]
            papel = atr.get("papel", atr_id)

            async def _op(client: httpx.AsyncClient) -> tuple[bool, int, Any]:
                resp = await client.delete(f"/nuvem/papeis/{atr_id}")
                if resp.status_code in (204, 404):
                    return True, resp.status_code, {"removido": resp.status_code == 204}
                return False, resp.status_code, resp.text

            await self._executar_com_retry("nuvem", "remover_atribuicao", f"{email}:{papel}", _op)
            return f"nuvem:{papel}"

        if not atribuicoes:
            return []
        return list(await asyncio.gather(*(_remover_um(a) for a in atribuicoes)))
