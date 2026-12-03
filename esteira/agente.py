"""Agente Google ADK para interpretar pedidos do RH consultando o diretório via MCP."""

import json
import re
import uuid

from google.adk.agents import LlmAgent
from google.adk.runners import InMemoryRunner
from google.adk.tools.mcp_tool import McpToolset, StreamableHTTPConnectionParams
from google.genai import types

from esteira.auditoria import AuditoriaPlugin
from esteira.config import GEMINI_MODEL, NIMBUS_DIRETORIO_MCP_URL
from esteira.modelos import PedidoExtraido

INSTRUCAO_AGENTE = """Você é o agente interpretador de pedidos de acesso da empresa Nimbus.
Sua única função é ler o pedido do RH (e eventuais respostas complementares) e retornar um JSON estruturado.

Regras obrigatórias:
1. Sempre consulte o diretório da Nimbus usando as ferramentas MCP disponíveis:
   - `listar_times` / `consultar_time` para validar o time;
   - `listar_cargos` para validar cargo e nível (`junior`, `pleno`, `senior`);
   - `consultar_colaborador` para validar a pessoa em casos de desligamento.
2. Nunca invente, chute ou assuma time, cargo, nível ou pessoa que não estejam no texto ou no diretório.
3. Converta nomes de times/cargos/níveis para os respectivos `id`s exatos do diretório (ex.: "Risco" -> "risco", "engenheira de software" -> "engenheiro-de-software", "plena" -> "pleno", "júnior" -> "junior", "sênior" -> "senior").
4. Se faltar algum dado obrigatório ou se o valor informado não existir no diretório, deixe o campo como `null` (ou preencha `pergunta_rh` com uma pergunta objetiva em português).
5. Responda APENAS com um objeto JSON válido (sem markdown, sem texto extra) com as chaves:
   - `tipo`: `"admissao"` ou `"desligamento"` (ou `null` se não for possível identificar)
   - `pessoa`: nome completo da pessoa (ou `null`)
   - `time`: id do time no diretório (ou `null` se ausente/inexistente)
   - `cargo`: id do cargo no diretório (ou `null` se ausente/inexistente)
   - `nivel`: `"junior"`, `"pleno"` ou `"senior"` (ou `null` se ausente/inexistente)
   - `pergunta_rh`: pergunta objetiva ao RH se algo estiver faltando ou inválido, caso contrário `null`.
"""


def criar_agente_interpretador() -> LlmAgent:
    """Cria o LlmAgent equipado com McpToolset e output_schema=PedidoExtraido."""
    toolset = McpToolset(
        connection_params=StreamableHTTPConnectionParams(url=NIMBUS_DIRETORIO_MCP_URL)
    )
    return LlmAgent(
        name="interpretador_pedido",
        model=GEMINI_MODEL,
        instruction=INSTRUCAO_AGENTE,
        tools=[toolset],
        output_schema=PedidoExtraido,
    )


def _extrair_json(texto: str) -> dict:
    limpo = texto.strip()
    bloco = re.search(r"\{.*\}", limpo, flags=re.DOTALL)
    if bloco:
        limpo = bloco.group(0)
    return json.loads(limpo)


async def interpretar_pedido_texto(
    pedido_id: str,
    texto_original: str,
    respostas_rh: list[str] | None = None,
) -> PedidoExtraido:
    """Executa o agente ADK para interpretar o pedido e retornar PedidoExtraido."""
    agente = criar_agente_interpretador()
    async with InMemoryRunner(
        agent=agente,
        app_name="esteira_interpretador",
        plugins=[AuditoriaPlugin()],
    ) as runner:
        session_id = f"interp-{uuid.uuid4()}"
        await runner.session_service.create_session(
            app_name="esteira_interpretador",
            user_id="rh",
            session_id=session_id,
            state={"pedido_id": pedido_id},
        )

        partes_prompt = [f"Pedido original do RH:\n{texto_original}"]
        if respostas_rh:
            partes_prompt.append("Respostas complementares do RH:")
            for idx, resp in enumerate(respostas_rh, start=1):
                partes_prompt.append(f"{idx}. {resp}")
        mensagem = types.Content(role="user", parts=[types.Part(text="\n".join(partes_prompt))])

        texto_final = ""
        async for event in runner.run_async(user_id="rh", session_id=session_id, new_message=mensagem):
            if event.is_final_response() and event.content and event.content.parts:
                pedacos = [
                    p.text
                    for p in event.content.parts
                    if getattr(p, "text", None) and not getattr(p, "thought", False)
                ]
                if pedacos:
                    texto_final = "\n".join(pedacos)

    if not texto_final:
        return PedidoExtraido(pergunta_rh="Não foi possível interpretar o pedido. Pode reformular?")

    try:
        dados = _extrair_json(texto_final)
        return PedidoExtraido.model_validate(dados)
    except Exception:
        return PedidoExtraido(pergunta_rh="Não foi possível estruturar o pedido. Pode informar os dados completos?")
