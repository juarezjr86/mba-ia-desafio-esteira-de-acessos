"""Configurações e variáveis de ambiente da esteira de acessos."""

import os
from pathlib import Path

from dotenv import load_dotenv

RAIZ = Path(__file__).resolve().parent.parent
load_dotenv(RAIZ / ".env")

CAMINHO_POLITICA = RAIZ / "dados" / "politica.json"
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
NIMBUS_SISTEMAS_URL = os.getenv("NIMBUS_SISTEMAS_URL", "http://localhost:8100").rstrip("/")
NIMBUS_DIRETORIO_MCP_URL = os.getenv("NIMBUS_DIRETORIO_MCP_URL", "http://localhost:8765/mcp")
ESTEIRA_DB_PATH = str(RAIZ / os.getenv("ESTEIRA_DB_PATH", "var/esteira.db"))
