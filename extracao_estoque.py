# ----------------------------------------------------------------------------
# Estoque Básico (MHA) -> parquet no Storage do Supabase
# Versão para rodar no GitHub Actions. Guarda só a FOTO MAIS RECENTE (sem histórico):
#   1. entra no MHA e exporta o relatório Estoque Básico do depósito
#   2. trata a base (mesmas regras do pipeline local)
#   3. sobe relatorios/estoque/estoque.parquet, substituindo o arquivo anterior
#   -> consultável no SQL Editor em bases.estoque e na Torre (Consulta de Estoque)
#
# Credenciais vêm de variáveis de ambiente (GitHub > Settings > Secrets and variables > Actions):
#   MHA_USUARIO, MHA_SENHA, SUPABASE_SERVICE_KEY
# Opcional: DEPOSITO (padrão 000300)
# ----------------------------------------------------------------------------
import os
import sys
import tempfile
from datetime import datetime as dt
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from playwright.sync_api import sync_playwright

DEPOSITO = os.environ.get("DEPOSITO", "000300").strip() or "000300"
MHA_EMPRESA, MHA_PLANTA = "1", "02"
TIMEOUT_RELATORIO = 600_000   # até 10 min para o relatório ficar pronto

SUPABASE_URL = (os.environ.get('SUPABASE_URL') or 'https://yyzkjyxstooklojlvteb.supabase.co').rstrip('/')  # projeto novo: variável SUPABASE_URL no GitHub
SUPABASE_ARQUIVO = "relatorios/estoque/estoque.parquet"   # bucket/caminho
MHA_LOGIN_URL = "https://tf.mhasistemas.net/arMHAzena_Prod/frmLogin.aspx"
MHA_RELATORIO_URL = "https://tf.mhasistemas.net/armhazena_prod/frmRelEstoqueBasico.aspx?Titulo=Est.+B%C3%A1sico"

COLUNAS = ["Endereço", "UA", "Produto", "Descrição", "Lote", "Status UA",
           "Fabr.", "Validade", "Un.", "Física", "Reserva", "Peso", "CX c/", "Caixas"]
# nomes simples (o SQL Editor e a Torre leem melhor sem acento/espaço)
RENOMEAR = {"Endereço": "endereco", "UA": "ua", "Produto": "produto", "Descrição": "descricao", "Lote": "lote",
            "Status UA": "status_ua", "Fabr.": "fabricacao", "Validade": "validade", "Un.": "unidade",
            "Física": "fisica", "Reserva": "reserva", "Peso": "peso", "CX c/": "cx_por_caixa", "Caixas": "caixas"}


def segredo(nome):
    valor = os.environ.get(nome, "").strip()
    if not valor:
        sys.exit(f"Variável de ambiente {nome} não definida (configure em GitHub > Secrets).")
    return valor


MHA_USUARIO = segredo("MHA_USUARIO")
MHA_SENHA = segredo("MHA_SENHA")
SUPABASE_KEY = segredo("SUPABASE_SERVICE_KEY")
AGORA = dt.now(ZoneInfo("America/Sao_Paulo")).replace(tzinfo=None)   # o runner do GitHub roda em UTC


def extrair(pasta):
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            context = browser.new_context(accept_downloads=True)
            page = context.new_page()
            page.goto(MHA_LOGIN_URL, wait_until="load")
            page.fill("#txtCpnCodigo", MHA_EMPRESA)
            page.fill("#txtpltCodigo", MHA_PLANTA)
            page.fill("#txtusrcodigo", MHA_USUARIO)
            page.fill("#txtusrSenha", MHA_SENHA)
            with page.expect_navigation(timeout=120_000):
                page.click("#btnLogin")

            page.goto(MHA_RELATORIO_URL, wait_until="load")
            page.click("#chkDEPCODIGO")
            page.fill("#pDEPCODIGOINI", DEPOSITO)
            page.fill("#pDEPCODIGOFIM", DEPOSITO)

            with page.expect_popup(timeout=120_000) as popup_info:
                page.click("#btnVisualizar")
            relatorio = popup_info.value
            relatorio.wait_for_load_state("load")

            exportar = relatorio.get_by_role("button", name="Exportar este relatório")
            exportar.wait_for(state="visible", timeout=TIMEOUT_RELATORIO)
            exportar.click()
            relatorio.get_by_role("button", name="Clique aqui para acessar opções", exact=True).click()
            relatorio.get_by_role("menuitem", name="Somente dados de pasta de").click()

            with relatorio.expect_download(timeout=TIMEOUT_RELATORIO) as download_info:
                relatorio.get_by_role("button", name="Exportar", exact=True).click()
            download = download_info.value
            arquivo = Path(pasta) / f"EstoqueBasico_{DEPOSITO}{Path(download.suggested_filename).suffix or '.xls'}"
            download.save_as(str(arquivo))
            return arquivo
        finally:
            browser.close()


def tratar(arquivo):
    """Lê as 14 colunas, remove cabeçalho e rodapé e conserva os códigos como texto (igual ao pipeline local)."""
    df = pd.read_excel(arquivo, header=None, skiprows=4, usecols=range(len(COLUNAS)), dtype={0: str, 1: str, 2: str, 4: str})
    df.columns = COLUNAS
    df = df[df["Produto"].notna() & df["Status UA"].notna()]
    df = df[~df["Endereço"].astype(str).str.startswith(("Total", "Página"))].copy()
    for c in ("Fabr.", "Validade"):
        df[c] = pd.to_datetime(df[c], errors="coerce")
    for c in ("Física", "Peso", "Caixas"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    for c in ("Reserva", "CX c/"):
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
    for c in ("Endereço", "UA", "Produto", "Descrição", "Lote", "Status UA", "Un."):
        df[c] = df[c].astype("string").str.strip()
    df = df.rename(columns=RENOMEAR).reset_index(drop=True)
    df["atualizacao"] = pd.Timestamp(AGORA)
    if df.empty:
        sys.exit("Relatório sem linhas válidas. Envio cancelado (o arquivo anterior continua no Supabase).")
    return df


def _cab(extra=None):
    h = {"apikey": SUPABASE_KEY}
    if SUPABASE_KEY.startswith("eyJ"):                # chave legada (JWT)
        h["Authorization"] = f"Bearer {SUPABASE_KEY}"
    h.update(extra or {})
    return h


def subir(df, pasta):
    temp = os.path.join(pasta, "estoque.parquet")
    df.to_parquet(temp, index=False, compression="snappy")   # snappy: a Torre (hyparquet) lê sem extensão extra
    with open(temp, "rb") as fh:
        r = requests.post(f"{SUPABASE_URL}/storage/v1/object/{SUPABASE_ARQUIVO}", data=fh, timeout=300,
                          headers=_cab({"Content-Type": "application/octet-stream", "x-upsert": "true"}))
    if not r.ok:
        sys.exit(f"Supabase: erro {r.status_code} ao subir o estoque: {r.text[:300]}")
    print(f"Supabase: {len(df):,} linhas ({os.path.getsize(temp) / 1e6:.1f} MB) -> {SUPABASE_ARQUIVO}")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as pasta:
        bruto = extrair(pasta)
        df = tratar(bruto)
        print(f"Estoque {DEPOSITO} em {AGORA:%d/%m %H:%M}: {len(df):,} linhas | {df['produto'].nunique():,} produtos | "
              f"{df['endereco'].nunique():,} endereços | física {df['fisica'].sum():,.0f} | reserva {df['reserva'].sum():,.0f}")
        subir(df, pasta)
