# Esteira de Acessos da Nimbus

Automação de admissão e desligamento da Nimbus construída com **Google ADK 2.2.0**, **FastAPI**, **MCP** e **SQLite**.

## Arquitetura

A solução separa a interpretação em linguagem natural (não determinística) das regras de negócio, validações e provisionamento (determinísticos):

1. **API (`esteira/api.py`)**: expõe `POST /pedidos`, `POST /pedidos/{pedido_id}/respostas`, `GET /pedidos/{pedido_id}` e `GET /pedidos/{pedido_id}/trilha` em `http://localhost:8000`. Orquestra o `Workflow` via `Runner` do Google ADK com `SqliteSessionService` (`var/esteira.db`), garantindo que pendências sobrevivam a reinícios da API. Cada `pedido_id` é protegido por `asyncio.Lock` contra respostas concorrentes.
2. **Agente interpretador (`esteira/agente.py`)**: `LlmAgent` (`interpretador_pedido`) com `output_schema=PedidoExtraido` e `McpToolset` (`StreamableHTTPConnectionParams`) conectado ao diretório em `http://localhost:8765/mcp`. Ele roda encapsulado dentro do nó `interpretar_e_validar` via `async with InMemoryRunner(...)` para isolar a conversa de interpretação e permitir validação determinística imediata em código antes de qualquer efeito colateral.
3. **Validação determinística via MCP (`esteira/diretorio.py`)**: mesmo com o agente consultando o diretório via `McpToolset`, o nó `interpretar_e_validar` confirma time, cargo, nível e colaborador diretamente contra o servidor MCP (`consultar_time`, `listar_cargos`, `consultar_colaborador`), sem ler `dados/diretorio.json`. Isso impede que alucinações ou chutes do modelo avancem no grafo.
4. **Grafo do Workflow (`esteira/workflow.py`)**:
   - `START` → `interpretar_e_validar` (`FunctionNode`, `rerun_on_resume=True`): interpreta, valida no diretório via MCP e pausa com `RequestInput` (`dado_faltante`) se faltar dado ou houver dado inválido. Quando válido, roteia via `ctx.route` para `"admissao"` ou `"desligamento"`.
   - **Admissão (fan-out paralelo + junção)**: `adm_email`, `adm_github`, `adm_chat`, `adm_nuvem` (apenas acessos não sensíveis) e `aprovacao_sensiveis` (`FunctionNode`, `rerun_on_resume=True`, pausando apenas o próprio ramo com `RequestInput` do tipo `aprovacao`). Todos convergem em `join_admissao` (`JoinNode`) → `finalizar`.
   - **Desligamento (fan-out paralelo + junção)**: `desl_email`, `desl_github`, `desl_chat`, `desl_nuvem` revogam em paralelo todos os acessos da pessoa nos 4 sistemas, convergindo em `join_desligamento` (`JoinNode`) → `finalizar`.
5. **Auditoria (`esteira/auditoria.py`)**: mantém tabelas próprias `pedidos` e `trilha` em SQLite (modo `WAL`, `timeout=30.0`, fechamento explícito com `contextlib.closing`) separadas do armazenamento interno de eventos do `SqliteSessionService`, complementadas pelo `AuditoriaPlugin(BasePlugin)`. Isso garante que tanto o pedido estruturado quanto perguntas/respostas do RH, decisão do gestor e cada tentativa nos sistemas fiquem consultáveis de forma ordenada após reinícios.

## Garantias

### 1. Quem decide acesso é a política
- **Arquivo:** `esteira/politica.py` (`calcular_acessos_admissao`)
- **Por que não depende do modelo:** o agente extrai apenas `time` e `nivel`; o cálculo dos acessos é 100% determinístico em código a partir de `dados/politica.json`, somando `todos`, `por_time[time_id]` e `por_nivel[nivel]` e separando `nao_sensiveis` de `sensiveis`.
```python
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
```

### 2. Nada sensível sem o gestor
- **Arquivo:** `esteira/workflow.py` (`_aprovacao_sensiveis`)
- **Por que não depende do modelo:** os ramos `adm_email`, `adm_github`, `adm_chat` e `adm_nuvem` leem apenas `ctx.state["acessos_nao_sensiveis"]`. Os sensíveis ficam isolados no nó `aprovacao_sensiveis`, que emite `RequestInput` com o gestor obtido via MCP e só provisiona se `aprovado is True`.
```python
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
```

### 3. Cada acesso acontece uma vez só
- **Arquivo:** `esteira/clientes.py` (`ClienteSistemas`)
- **Por que não depende do modelo:** retentativas e idempotência são garantidas em código por sistema (`_executar_com_retry` para `500/502/503/504` e erros de rede; `201/409` no e-mail; `PUT` idempotente no GitHub; `Idempotency-Key` determinística no chat; `GET` antes de `POST` na nuvem):
```python
# Chat: chave determinística evita duplicação em retentativas
chave = f"{self.pedido_id}:{canal}:{email}"
resp = await client.post(
    f"/chat/canais/{canal}/membros",
    json={"email": email},
    headers={"Idempotency-Key": chave},
)

# Nuvem: consulta antes de gravar evita duplicação após 504 (grava_e_falha)
consulta = await client.get("/nuvem/papeis", params={"email": email})
if consulta.status_code != 200:
    return False, consulta.status_code, consulta.text
if any(a.get("papel") == papel for a in consulta.json().get("atribuicoes", [])):
    return True, 200, {"ja_existia": True, "email": email, "papel": papel}
```

### 4. Os quatro sistemas em paralelo
- **Arquivo:** `esteira/workflow.py` (`criar_workflow`)
- **Por que não depende do modelo:** o paralelismo é definido estruturalmente no grafo do `Workflow` do ADK 2.2.0 com arestas paralelas saindo de `interpretar_e_validar` e convergindo em `JoinNode`:
```python
Edge(from_node=no_interpretar, to_node=no_adm_email, route="admissao"),
Edge(from_node=no_interpretar, to_node=no_adm_github, route="admissao"),
Edge(from_node=no_interpretar, to_node=no_adm_chat, route="admissao"),
Edge(from_node=no_interpretar, to_node=no_adm_nuvem, route="admissao"),
Edge(from_node=no_interpretar, to_node=no_aprovacao, route="admissao"),
```

### 5. Desligamento não deixa sobra
- **Arquivos:** `esteira/politica.py` (`listar_todos_recursos_politica`), `esteira/workflow.py` (`_desl_*`) e `esteira/clientes.py` (`remover_*`)
- **Por que não depende do modelo:** o desligamento percorre determinísticamente todos os times do GitHub e canais de chat existentes na política, além de consultar `GET /nuvem/papeis?email=...` (com retry) para remover cada atribuição individualmente, sem tocar acessos de terceiros:
```python
res_lista = await self._executar_com_retry("nuvem", "listar_atribuicoes", email, _listar)
atribuicoes = res_lista["dados"].get("atribuicoes", [])
return list(await asyncio.gather(*(_remover_um(a) for a in atribuicoes)))
```

## Como rodar

### Pré-requisitos
- Python 3.12+
- `uv`
- Chave de API do Google AI Studio (`GOOGLE_API_KEY`)

### Configuração
1. Instale as dependências:
   ```bash
   uv sync
   ```
2. Copie `.env.example` para `.env` e preencha `GOOGLE_API_KEY`:
   ```env
   GOOGLE_API_KEY=sua-chave-do-google-ai-studio
   GEMINI_MODEL=gemini-3.5-flash-lite
   NIMBUS_SISTEMAS_URL=http://localhost:8100
   NIMBUS_DIRETORIO_MCP_URL=http://localhost:8765/mcp
   ESTEIRA_DB_PATH=var/esteira.db
   ```

### Subindo os serviços (3 terminais na raiz do projeto)
Terminal 1 — Sistemas simulados:
```bash
uv run nimbus-sistemas
```
Terminal 2 — Diretório MCP:
```bash
uv run nimbus-diretorio
```
Terminal 3 — API da Esteira (`http://localhost:8000`):
```bash
uv run esteira-api
```
