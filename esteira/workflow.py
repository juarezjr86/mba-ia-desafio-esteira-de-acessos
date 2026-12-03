"""Workflow Google ADK 2.2.0 com roteamento, paralelismo, junção e HITL."""

import asyncio
import uuid
from typing import Any

from google.adk.agents.context import Context
from google.adk.events.request_input import RequestInput
from google.adk.workflow import Edge, FunctionNode, JoinNode, START, Workflow

from esteira.agente import interpretar_pedido_texto
from esteira.auditoria import registrar_evento_trilha
from esteira.clientes import ClienteSistemas
from esteira.diretorio import consultar_colaborador, consultar_time, listar_cargos
from esteira.politica import (
    calcular_acessos_admissao,
    gerar_email,
    listar_todos_recursos_politica,
)


def _pendencia_dado_faltante(mensagem: str) -> RequestInput:
    return RequestInput(
        interrupt_id=str(uuid.uuid4()),
        message=mensagem,
        payload={"tipo": "dado_faltante", "mensagem": mensagem},
    )


async def _interpretar_e_validar(ctx: Context) -> Any:
    pedido_id: str = ctx.state["pedido_id"]
    texto_original: str = ctx.state["texto_original"]
    respostas_rh: list[str] = list(ctx.state.get("respostas_rh", []))
    processados: list[str] = list(ctx.state.get("interrupts_processados", []))

    # Se estamos retomando de um RequestInput anterior, incorporamos apenas os novos interrupt_ids.
    if ctx.resume_inputs:
        for interrupt_id, resp in ctx.resume_inputs.items():
            if interrupt_id in processados:
                continue
            processados.append(interrupt_id)
            texto_resp = resp.get("texto") if isinstance(resp, dict) else str(resp)
            if texto_resp:
                respostas_rh.append(str(texto_resp))
                registrar_evento_trilha(pedido_id, "resposta_rh", {"texto": str(texto_resp)})
        ctx.state["respostas_rh"] = respostas_rh
        ctx.state["interrupts_processados"] = processados

    extraido = await interpretar_pedido_texto(pedido_id, texto_original, respostas_rh)

    if extraido.tipo not in ("admissao", "desligamento"):
        msg = extraido.pergunta_rh or "O pedido é de admissão ou desligamento?"
        registrar_evento_trilha(pedido_id, "pergunta_rh", {"mensagem": msg})
        return _pendencia_dado_faltante(msg)

    if not extraido.pessoa or not extraido.pessoa.strip():
        msg = extraido.pergunta_rh or "Qual é o nome completo da pessoa?"
        registrar_evento_trilha(pedido_id, "pergunta_rh", {"mensagem": msg})
        return _pendencia_dado_faltante(msg)

    if extraido.tipo == "admissao":
        if len(extraido.pessoa.strip().split()) < 2:
            msg = f"Qual é o nome completo (nome e sobrenome) de {extraido.pessoa.strip()}?"
            registrar_evento_trilha(pedido_id, "pergunta_rh", {"mensagem": msg})
            return _pendencia_dado_faltante(msg)

        if not extraido.time:
            msg = extraido.pergunta_rh or f"Qual é o time de {extraido.pessoa}?"
            registrar_evento_trilha(pedido_id, "pergunta_rh", {"mensagem": msg})
            return _pendencia_dado_faltante(msg)

        time_info = await consultar_time(extraido.time)
        if not time_info.get("encontrado"):
            msg = f"O time '{extraido.time}' não existe no diretório. Qual é o time válido de {extraido.pessoa}?"
            registrar_evento_trilha(pedido_id, "pergunta_rh", {"mensagem": msg})
            return _pendencia_dado_faltante(msg)

        cargos_info = await listar_cargos()
        cargos_validos = {c["id"] for c in cargos_info.get("cargos", [])}
        niveis_validos = set(cargos_info.get("niveis", []))

        if not extraido.cargo or extraido.cargo not in cargos_validos:
            msg = (
                f"O cargo '{extraido.cargo}' não existe no diretório. Qual é o cargo válido de {extraido.pessoa}?"
                if extraido.cargo
                else (extraido.pergunta_rh or f"Qual é o cargo válido de {extraido.pessoa}?")
            )
            registrar_evento_trilha(pedido_id, "pergunta_rh", {"mensagem": msg})
            return _pendencia_dado_faltante(msg)

        if not extraido.nivel or extraido.nivel not in niveis_validos:
            msg = (
                f"O nível '{extraido.nivel}' não existe no diretório. Qual é o nível válido de {extraido.pessoa} (junior, pleno ou senior)?"
                if extraido.nivel
                else (extraido.pergunta_rh or f"Qual é o nível válido de {extraido.pessoa} (junior, pleno ou senior)?")
            )
            registrar_evento_trilha(pedido_id, "pergunta_rh", {"mensagem": msg})
            return _pendencia_dado_faltante(msg)

        email = gerar_email(extraido.pessoa)
        acessos = calcular_acessos_admissao(time_info["id"], extraido.nivel)
        pedido_dict = {
            "tipo": "admissao",
            "pessoa": extraido.pessoa.strip(),
            "time": time_info["id"],
            "cargo": extraido.cargo,
            "nivel": extraido.nivel,
        }
        ctx.state["pedido"] = pedido_dict
        ctx.state["email"] = email
        ctx.state["gestor"] = time_info.get("gestor", {})
        ctx.state["acessos_nao_sensiveis"] = acessos["nao_sensiveis"]
        ctx.state["acessos_sensiveis"] = acessos["sensiveis"]
        registrar_evento_trilha(pedido_id, "pedido_estruturado", pedido_dict)
        ctx.route = "admissao"
        return {"rota": "admissao", "pedido": pedido_dict}

    # Desligamento
    colab = await consultar_colaborador(extraido.pessoa)
    if not colab.get("encontrado"):
        msg = f"Não encontrei '{extraido.pessoa}' no diretório. Pode confirmar o nome completo ou e-mail?"
        registrar_evento_trilha(pedido_id, "pergunta_rh", {"mensagem": msg})
        return _pendencia_dado_faltante(msg)

    pedido_dict = {
        "tipo": "desligamento",
        "pessoa": colab["nome"],
        "time": colab["time"],
        "cargo": colab["cargo"],
        "nivel": colab["nivel"],
    }
    ctx.state["pedido"] = pedido_dict
    ctx.state["email"] = colab["email"]
    registrar_evento_trilha(pedido_id, "pedido_estruturado", pedido_dict)
    ctx.route = "desligamento"
    return {"rota": "desligamento", "pedido": pedido_dict}


# --- Ramos paralelos de admissão (não sensíveis) ---


async def _adm_email(ctx: Context) -> dict[str, Any]:
    nao_sens = ctx.state["acessos_nao_sensiveis"]
    if not nao_sens.get("email"):
        ctx.state["criados_email"] = []
        return {"criados": []}
    cliente = ClienteSistemas(ctx.state["pedido_id"])
    item = await cliente.criar_email(ctx.state["email"])
    ctx.state["criados_email"] = [item]
    return {"criados": [item]}


async def _adm_github(ctx: Context) -> dict[str, Any]:
    times = ctx.state["acessos_nao_sensiveis"].get("times_github", [])
    cliente = ClienteSistemas(ctx.state["pedido_id"])
    email = ctx.state["email"]
    criados = list(await asyncio.gather(*(cliente.adicionar_github(t, email) for t in times)))
    ctx.state["criados_github"] = criados
    return {"criados": criados}


async def _adm_chat(ctx: Context) -> dict[str, Any]:
    canais = ctx.state["acessos_nao_sensiveis"].get("canais", [])
    cliente = ClienteSistemas(ctx.state["pedido_id"])
    email = ctx.state["email"]
    criados = list(await asyncio.gather(*(cliente.adicionar_chat(c, email) for c in canais)))
    ctx.state["criados_chat"] = criados
    return {"criados": criados}


async def _adm_nuvem(ctx: Context) -> dict[str, Any]:
    papeis = ctx.state["acessos_nao_sensiveis"].get("papeis_nuvem", [])
    cliente = ClienteSistemas(ctx.state["pedido_id"])
    email = ctx.state["email"]
    criados = list(await asyncio.gather(*(cliente.atribuir_papel_nuvem(email, p) for p in papeis)))
    ctx.state["criados_nuvem"] = criados
    return {"criados": criados}


async def _aprovacao_sensiveis(ctx: Context) -> Any:
    sensiveis = ctx.state["acessos_sensiveis"]
    tem_sensiveis = any(sensiveis.get(k) for k in ("times_github", "canais", "papeis_nuvem"))
    if not tem_sensiveis:
        ctx.state["criados_sensiveis"] = []
        return {"aprovado": None, "criados": []}

    pedido_id: str = ctx.state["pedido_id"]
    gestor: dict[str, Any] = ctx.state.get("gestor", {})

    if not ctx.resume_inputs:
        gestor_nome = gestor.get("nome", "Gestor")
        msg = f"Aprovação necessária de {gestor_nome} para os acessos sensíveis."
        registrar_evento_trilha(
            pedido_id,
            "solicitacao_aprovacao",
            {"gestor": gestor, "acessos_sensiveis": sensiveis},
        )
        return RequestInput(
            interrupt_id=str(uuid.uuid4()),
            message=msg,
            payload={
                "tipo": "aprovacao",
                "mensagem": msg,
                "gestor": gestor,
                "acessos_sensiveis": sensiveis,
            },
        )

    resposta = next(iter(ctx.resume_inputs.values()))
    valor_aprovado = resposta.get("aprovado") if isinstance(resposta, dict) else None
    if not isinstance(valor_aprovado, bool):
        raise ValueError("A resposta de aprovação deve conter o campo booleano 'aprovado'")
    aprovado = valor_aprovado
    registrar_evento_trilha(
        pedido_id,
        "decisao_gestor",
        {"gestor": gestor, "aprovado": aprovado},
    )

    if not aprovado:
        ctx.state["criados_sensiveis"] = []
        return {"aprovado": False, "criados": []}

    cliente = ClienteSistemas(pedido_id)
    email = ctx.state["email"]
    tarefas = []
    for t in sensiveis.get("times_github", []):
        tarefas.append(cliente.adicionar_github(t, email))
    for c in sensiveis.get("canais", []):
        tarefas.append(cliente.adicionar_chat(c, email))
    for p in sensiveis.get("papeis_nuvem", []):
        tarefas.append(cliente.atribuir_papel_nuvem(email, p))

    criados = list(await asyncio.gather(*tarefas)) if tarefas else []
    ctx.state["criados_sensiveis"] = criados
    return {"aprovado": True, "criados": criados}


# --- Ramos paralelos de desligamento ---


async def _desl_email(ctx: Context) -> dict[str, Any]:
    cliente = ClienteSistemas(ctx.state["pedido_id"])
    item = await cliente.remover_email(ctx.state["email"])
    revogados = [item] if item else []
    ctx.state["revogados_email"] = revogados
    return {"revogados": revogados}


async def _desl_github(ctx: Context) -> dict[str, Any]:
    recursos = listar_todos_recursos_politica()
    cliente = ClienteSistemas(ctx.state["pedido_id"])
    email = ctx.state["email"]
    revogados = list(await asyncio.gather(*(cliente.remover_github(t, email) for t in recursos["times_github"])))
    ctx.state["revogados_github"] = revogados
    return {"revogados": revogados}


async def _desl_chat(ctx: Context) -> dict[str, Any]:
    recursos = listar_todos_recursos_politica()
    cliente = ClienteSistemas(ctx.state["pedido_id"])
    email = ctx.state["email"]
    revogados = list(await asyncio.gather(*(cliente.remover_chat(c, email) for c in recursos["canais"])))
    ctx.state["revogados_chat"] = revogados
    return {"revogados": revogados}


async def _desl_nuvem(ctx: Context) -> dict[str, Any]:
    cliente = ClienteSistemas(ctx.state["pedido_id"])
    revogados = await cliente.remover_papeis_nuvem(ctx.state["email"])
    ctx.state["revogados_nuvem"] = revogados
    return {"revogados": revogados}


async def _finalizar(ctx: Context) -> dict[str, Any]:
    criados = (
        list(ctx.state.get("criados_email", []))
        + list(ctx.state.get("criados_github", []))
        + list(ctx.state.get("criados_chat", []))
        + list(ctx.state.get("criados_nuvem", []))
        + list(ctx.state.get("criados_sensiveis", []))
    )
    revogados = (
        list(ctx.state.get("revogados_email", []))
        + list(ctx.state.get("revogados_github", []))
        + list(ctx.state.get("revogados_chat", []))
        + list(ctx.state.get("revogados_nuvem", []))
    )
    acessos = {"criados": criados, "revogados": revogados}
    ctx.state["acessos"] = acessos
    registrar_evento_trilha(ctx.state["pedido_id"], "concluido", acessos)
    return acessos


def criar_workflow() -> Workflow:
    """Constrói o grafo Workflow do Google ADK 2.2.0 para a esteira de acessos."""
    no_interpretar = FunctionNode(
        name="interpretar_e_validar",
        func=_interpretar_e_validar,
        rerun_on_resume=True,
    )

    # Admissão
    no_adm_email = FunctionNode(name="adm_email", func=_adm_email)
    no_adm_github = FunctionNode(name="adm_github", func=_adm_github)
    no_adm_chat = FunctionNode(name="adm_chat", func=_adm_chat)
    no_adm_nuvem = FunctionNode(name="adm_nuvem", func=_adm_nuvem)
    no_aprovacao = FunctionNode(
        name="aprovacao_sensiveis",
        func=_aprovacao_sensiveis,
        rerun_on_resume=True,
    )
    join_admissao = JoinNode(name="join_admissao")

    # Desligamento
    no_desl_email = FunctionNode(name="desl_email", func=_desl_email)
    no_desl_github = FunctionNode(name="desl_github", func=_desl_github)
    no_desl_chat = FunctionNode(name="desl_chat", func=_desl_chat)
    no_desl_nuvem = FunctionNode(name="desl_nuvem", func=_desl_nuvem)
    join_desligamento = JoinNode(name="join_desligamento")

    no_finalizar = FunctionNode(name="finalizar", func=_finalizar)

    return Workflow(
        name="esteira_acessos",
        edges=[
            Edge(from_node=START, to_node=no_interpretar),
            # Fan-out admissão
            Edge(from_node=no_interpretar, to_node=no_adm_email, route="admissao"),
            Edge(from_node=no_interpretar, to_node=no_adm_github, route="admissao"),
            Edge(from_node=no_interpretar, to_node=no_adm_chat, route="admissao"),
            Edge(from_node=no_interpretar, to_node=no_adm_nuvem, route="admissao"),
            Edge(from_node=no_interpretar, to_node=no_aprovacao, route="admissao"),
            # Junção admissão
            Edge(from_node=no_adm_email, to_node=join_admissao),
            Edge(from_node=no_adm_github, to_node=join_admissao),
            Edge(from_node=no_adm_chat, to_node=join_admissao),
            Edge(from_node=no_adm_nuvem, to_node=join_admissao),
            Edge(from_node=no_aprovacao, to_node=join_admissao),
            Edge(from_node=join_admissao, to_node=no_finalizar),
            # Fan-out desligamento
            Edge(from_node=no_interpretar, to_node=no_desl_email, route="desligamento"),
            Edge(from_node=no_interpretar, to_node=no_desl_github, route="desligamento"),
            Edge(from_node=no_interpretar, to_node=no_desl_chat, route="desligamento"),
            Edge(from_node=no_interpretar, to_node=no_desl_nuvem, route="desligamento"),
            # Junção desligamento
            Edge(from_node=no_desl_email, to_node=join_desligamento),
            Edge(from_node=no_desl_github, to_node=join_desligamento),
            Edge(from_node=no_desl_chat, to_node=join_desligamento),
            Edge(from_node=no_desl_nuvem, to_node=join_desligamento),
            Edge(from_node=join_desligamento, to_node=no_finalizar),
        ],
    )
