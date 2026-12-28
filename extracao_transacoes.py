# ----------------------------------------------------------------------------
# Extração de transações do MHA -> base acumulada no Supabase (Storage)
# Versão para rodar no GitHub Actions (sem acesso ao G:).
#
# A base acumulada fica no próprio Supabase:
#   1. baixa relatorios/transacoes/transacoes.parquet do Storage
#   2. extrai ontem + hoje do MHA e trata
#   3. junta, remove duplicadas e sobe de volta (substitui o arquivo)
#   -> consultável no SQL Editor em bases.transacoes
#
# Credenciais vêm de variáveis de ambiente (GitHub > Settings > Secrets and variables > Actions):
#   MHA_USUARIO, MHA_SENHA, SUPABASE_SERVICE_KEY
# Nunca coloque senha ou chave neste arquivo: ele fica no repositório.
# ----------------------------------------------------------------------------
import io
import os
import sys
import tempfile
from datetime import datetime as dt
from zoneinfo import ZoneInfo

import pandas as pd
import requests

import cache_sb
from dateutil.relativedelta import relativedelta
from playwright.sync_api import sync_playwright

TIMEOUT_RELATORIO = 20 * 60 * 1000   # 20 minutos (em milissegundos)

SUPABASE_URL = (os.environ.get('SUPABASE_URL') or 'https://yyzkjyxstooklojlvteb.supabase.co').rstrip('/')  # projeto novo: variável SUPABASE_URL no GitHub
SUPABASE_ARQUIVO = "relatorios/transacoes/transacoes.parquet"   # bucket/caminho

MHA_LOGIN_URL = "https://tf.mhasistemas.net/arMHAzena_Prod/frmLogin.aspx"
MHA_RELATORIO_URL = ("https://tf.mhasistemas.net/armhazena_prod/frmRelTransacaoDCS.aspx?Titulo="
                     "Transa%C3%A7%C3%B5es%20com%20pedido%20de%20sa%C3%ADda%20do%20tipo%20Remessa")
MHA_EMPRESA, MHA_PLANTA = "1", "02"


def segredo(nome):
    valor = os.environ.get(nome, "").strip()
    if not valor:
        sys.exit(f"Variável de ambiente {nome} não definida (configure em GitHub > Secrets).")
    return valor


MHA_USUARIO = segredo("MHA_USUARIO")
MHA_SENHA = segredo("MHA_SENHA")
SUPABASE_KEY = segredo("SUPABASE_SERVICE_KEY")

# O runner do GitHub roda em UTC: as datas do filtro seguem o horário de São Paulo
AGORA = dt.now(ZoneInfo("America/Sao_Paulo"))
hoje = AGORA.strftime("%d/%m/%Y")
ontem = (AGORA - relativedelta(days=1)).strftime("%d/%m/%Y")

COLUNAS_TR = ["Data", "Tipo", "Tipo Descrição", "Doc.", "Usuário", "Endereço", "UA", "Produto",
              "Lote", "Validade", "Pedido", "C. Dest. Fat.", "Saldo Anterior", "Qtde Movim."]
COLS = {"Data": "data", "Tipo": "tipo", "Tipo Descrição": "tipo_descricao", "Doc.": "doc",
        "Usuário": "usuario", "Endereço": "endereco", "UA": "ua", "Produto": "produto", "Lote": "lote",
        "Validade": "validade", "C. Dest. Fat.": "c_dest_fat", "Saldo Anterior": "saldo_anterior",
        "Qtde Movim.": "qtde_movim"}
TEXTO = ["tipo", "tipo_descricao", "doc", "usuario", "endereco", "ua", "produto", "lote", "c_dest_fat"]


def _cab(extra=None):
    h = {"apikey": SUPABASE_KEY}
    if SUPABASE_KEY.startswith("eyJ"):                # chave legada (JWT)
        h["Authorization"] = f"Bearer {SUPABASE_KEY}"
    h.update(extra or {})
    return h


def padronizar(df):
    """Mesmos tipos e nomes do arquivo no Supabase, para a junção não gerar duplicadas falsas."""
    df = df.rename(columns={k: v for k, v in COLS.items() if k in df.columns})   # aceita a base antiga do PC (nomes originais)
    for c in TEXTO:
        df[c] = df[c].astype("string").str.strip().str.replace(r"\.0$", "", regex=True).replace("", pd.NA)
    for c in ["data", "validade"]:
        df[c] = pd.to_datetime(df[c], errors="coerce").astype("datetime64[us]")
    for c in ["saldo_anterior", "qtde_movim"]:
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
    df["sku"] = df["produto"].str.split(" ").str[0]
    return df[list(COLS.values()) + ["sku"]]


def tratar_transacoes(arquivo):
    """Transforma o Excel bruto do Crystal (Transações com pedido de saída - Remessa) na base limpa."""
    df = pd.read_excel(arquivo, header=None, usecols=range(len(COLUNAS_TR)),
                       dtype={3: str, 5: str, 6: str, 10: str, 11: str})
    df.columns = COLUNAS_TR
    # só linhas de transação (primeira coluna com data/hora): sai cabeçalho, grupos por dia, totais e rodapé
    df["Data"] = pd.to_datetime(df["Data"], errors="coerce", format="mixed")
    df = df[df["Data"].notna() & df["Produto"].notna()].drop(columns=["Pedido"])
    df = df.rename(columns=COLS)
    return padronizar(df).drop_duplicates().reset_index(drop=True)


def baixar_base():
    # usa a cópia do cache do GitHub se o arquivo no Supabase não mudou (economiza transferência)
    caminho = SUPABASE_ARQUIVO.split('/', 1)[1]
    local = cache_sb.copia_local(caminho)             # pode ser a última versão do projeto antigo
    b = cache_sb.baixar_bytes(SUPABASE_KEY, caminho)
    partes = [x for x in (b, local if local != b else None) if x is not None]
    if not partes:                                    # primeira vez: ainda não existe
        print("Base no Supabase ainda não existe; começando do zero.")
        return None
    if len(partes) == 2:
        print("Juntando a base do Supabase com a cópia guardada no cache (histórico do projeto antigo).")
    df = pd.concat([padronizar(pd.read_parquet(io.BytesIO(x))) for x in partes], ignore_index=True)
    return df.drop_duplicates(keep="last").sort_values("data", kind="stable").reset_index(drop=True)


def subir_base(df, pasta):
    temp = os.path.join(pasta, "transacoes.parquet")
    df.to_parquet(temp, index=False, compression="zstd")
    with open(temp, "rb") as fh:
        r = requests.post(f"{SUPABASE_URL}/storage/v1/object/{SUPABASE_ARQUIVO}", data=fh, timeout=600,
                          headers=_cab({"Content-Type": "application/octet-stream", "x-upsert": "true"}))
    if not r.ok:
        sys.exit(f"Supabase: erro {r.status_code} ao subir a base: {r.text[:300]}")
    cache_sb.guardar(SUPABASE_KEY, SUPABASE_ARQUIVO.split('/', 1)[1], temp)
    mb = os.path.getsize(temp) / 1e6
    print(f"Supabase: {len(df):,} transações ({mb:.1f} MB) -> {SUPABASE_ARQUIVO}")
    if mb > 45:
        print("ATENÇÃO: arquivo perto do limite de 50 MB; hora de quebrar por mês.")


def extrair(pasta, ini=None, fim=None):
    ini, fim = ini or ontem, fim or hoje
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)   # no GitHub não há tela
        context = browser.new_context(accept_downloads=True)
        page = context.new_page()
        page.goto(MHA_LOGIN_URL, wait_until="load")
        page.fill('xpath=//*[@id="txtCpnCodigo"]', MHA_EMPRESA)
        page.fill('xpath=//*[@id="txtpltCodigo"]', MHA_PLANTA)
        page.fill('xpath=//*[@id="txtusrcodigo"]', MHA_USUARIO)
        page.fill('xpath=//*[@id="txtusrSenha"]', MHA_SENHA)
        with page.expect_navigation():
            page.click('xpath=//*[@id="btnLogin"]')
        page.goto(MHA_RELATORIO_URL, wait_until="load")
        page.click('xpath=//*[@id="chkTRADOCUMENTO"]')
        page.click('xpath=//*[@id="chkTRADATAINCLUSAO"]')
        page.click('xpath=//*[@id="chkUsarPedido"]')
        page.fill('xpath=//*[@id="pTITCODIGOINI"]', 'S')
        page.fill('xpath=//*[@id="pTITCODIGOFIM"]', 'SZZZZ')
        page.fill('xpath=//*[@id="pTRADATAINCLUSAOINI"]', ini)
        page.fill('xpath=//*[@id="pTRADATAINCLUSAOFIM"]', fim)
        page.fill('xpath=//*[@id="txtUsarPedidoIni"]', '0')
        page.fill('xpath=//*[@id="txtUsarPedidoFim"]', 'Z')
        with page.expect_popup(timeout=TIMEOUT_RELATORIO) as popup_info:
            page.click('xpath=//*[@id="btnVisualizar"]')
        page1 = popup_info.value
        page1.wait_for_load_state("load", timeout=TIMEOUT_RELATORIO)
        page1.get_by_role("button", name="Exportar este relatório").wait_for(state="visible", timeout=TIMEOUT_RELATORIO)
        page1.get_by_role("button", name="Exportar este relatório").click()
        page1.get_by_role("button", name="Clique aqui para acessar opções", exact=True).click()
        page1.get_by_role("menuitem", name="Somente dados de pasta de").click()
        with page1.expect_download(timeout=TIMEOUT_RELATORIO) as download_info:
            page1.get_by_role("button", name="Exportar", exact=True).click()
        download = download_info.value
        extensao = os.path.splitext(download.suggested_filename)[1] or ".xls"
        arquivo = os.path.join(pasta, f"transacoes_{ini.replace('/', '')}_{fim.replace('/', '')}{extensao}")
        download.save_as(arquivo)
        browser.close()
    return arquivo


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as pasta:
        # TRANSACOES_DESDE=dd/mm/aaaa (Run workflow > "transacoes_desde"): recupera um período sem extração,
        # em blocos de 4 dias; sem ela, extrai só ontem + hoje (rotina normal)
        desde = os.environ.get("TRANSACOES_DESDE", "").strip()
        periodos = [(ontem, hoje)]
        if desde:
            d0, d1 = dt.strptime(desde, "%d/%m/%Y").date(), AGORA.date()
            periodos = []
            while d0 <= d1:
                f = min(d0 + relativedelta(days=3), d1)
                periodos.append((d0.strftime("%d/%m/%Y"), f.strftime("%d/%m/%Y")))
                d0 = f + relativedelta(days=1)
        blocos = []
        for ini, fim in periodos:
            df = tratar_transacoes(extrair(pasta, ini, fim))
            print(f"Extração {ini} a {fim}: {len(df):,} transações | Qtde Movim.: {df['qtde_movim'].sum():,.0f}")
            blocos.append(df)
        novo = pd.concat(blocos, ignore_index=True).drop_duplicates().reset_index(drop=True)

        base = baixar_base()
        final = novo if base is None else pd.concat([base, novo], ignore_index=True)
        final = final.drop_duplicates(keep="last").sort_values("data", kind="stable").reset_index(drop=True)
        print(f"Base: {len(final):,} transações | {final['data'].min():%d/%m/%Y} a {final['data'].max():%d/%m/%Y}"
              + ("" if base is None else f" | {len(final) - len(base):+,} novas"))

        if base is not None and len(final) < len(base):
            sys.exit("Base final menor que a anterior; envio cancelado por segurança.")
        subir_base(final, pasta)
