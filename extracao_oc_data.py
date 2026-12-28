# ----------------------------------------------------------------------------
# Extração OC por data (MHA) -> parquet no Storage do Supabase
# Versão para rodar no GitHub Actions (sem acesso ao G:).
#
# Consulta as OCs reservadas nos últimos 45 dias e junta com a base acumulada:
#   1. baixa relatorios/oc_data/oc_data.parquet do Storage
#   2. OC que já existe recebe as datas/NF mais recentes; OC nova entra;
#      OC que saiu da janela de 45 dias continua no arquivo (vira histórico)
#   3. sobe de volta, substituindo o arquivo
#   -> consultável no SQL Editor em bases.oc_data
#
# Credenciais vêm de variáveis de ambiente (GitHub > Settings > Secrets and variables > Actions):
#   MHA_USUARIO, MHA_SENHA, SUPABASE_SERVICE_KEY
# ----------------------------------------------------------------------------
import io
import os
import sys
import tempfile
from datetime import datetime as dt, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import requests

import cache_sb
from playwright.sync_api import sync_playwright

JANELA_DIAS = 45
TIMEOUT_CONSULTA = 600_000   # até 10 min para a consulta terminar

SUPABASE_URL = (os.environ.get('SUPABASE_URL') or 'https://xdsaghddziiwbqrkvdjj.supabase.co').rstrip('/')  # projeto novo: variável SUPABASE_URL no GitHub
SUPABASE_ARQUIVO = "relatorios/oc_data/oc_data.parquet"   # bucket/caminho
MHA_LOGIN_URL = "https://tf.mhasistemas.net/arMHAzena_Prod/frmLogin.aspx"
MHA_CONSULTA_URL = "https://tf.mhasistemas.net/arMHAzena_Prod/frmConsultaExecuta.aspx?Titulo=Executa"
MHA_EMPRESA, MHA_PLANTA = "1", "02"


def segredo(nome):
    valor = os.environ.get(nome, "").strip()
    if not valor:
        sys.exit(f"Variável de ambiente {nome} não definida (configure em GitHub > Secrets).")
    return valor


MHA_USUARIO = segredo("MHA_USUARIO")
MHA_SENHA = segredo("MHA_SENHA")
SUPABASE_KEY = segredo("SUPABASE_SERVICE_KEY")

AGORA = dt.now(ZoneInfo("America/Sao_Paulo"))     # o runner do GitHub roda em UTC
hoje = AGORA.strftime("%d/%m/%Y")
data_inicio = (AGORA - timedelta(days=JANELA_DIAS)).strftime("%d/%m/%Y")

COL_DATA = ['INCLUSÃO DA OC', 'GERAÇÃO DA SEPARAÇÃO', 'FIM DA SEPARAÇÃO', 'FIM DA CONFERÊNCIA']
COLS = {'PEDIDO LINX': 'pedido_linx', 'NF': 'nf', 'OC': 'oc', 'INCLUSÃO DA OC': 'inclusao_oc',
        'GERAÇÃO DA SEPARAÇÃO': 'geracao_separacao', 'FIM DA SEPARAÇÃO': 'fim_separacao',
        'FIM DA CONFERÊNCIA': 'fim_conferencia', 'ULTIMA ATUALIZACAO': 'ultima_atualizacao'}


def extrair(pasta):
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        context = browser.new_context(accept_downloads=True)
        page = context.new_page()
        page.goto(MHA_LOGIN_URL, wait_until="load")
        page.fill('xpath=//*[@id="txtCpnCodigo"]', MHA_EMPRESA)
        page.fill('xpath=//*[@id="txtpltCodigo"]', MHA_PLANTA)
        page.fill('xpath=//*[@id="txtusrcodigo"]', MHA_USUARIO)
        page.fill('xpath=//*[@id="txtusrSenha"]', MHA_SENHA)
        with page.expect_navigation():
            page.click('xpath=//*[@id="btnLogin"]')

        # Consulta: OC por data de reserva
        page.goto(MHA_CONSULTA_URL, wait_until="load")
        page.click('xpath=//*[@id="TreeView1t187"]')
        page.click('xpath=//*[@id="TreeView1t198"]')
        page.fill('xpath=//*[@id="OC.CPNCODIGO10"]', MHA_EMPRESA)
        page.fill('xpath=//*[@id="OC.PLTCODIGO20"]', MHA_PLANTA)
        page.fill('xpath=//*[@id="OC.ORCDATARESERVA30"]', data_inicio)
        page.fill('xpath=//*[@id="ORCDATARESERVA40"]', hoje)
        page.click('xpath=//*[@id="btnExecuta"]')
        page.wait_for_load_state("networkidle", timeout=TIMEOUT_CONSULTA)

        with page.expect_download(timeout=TIMEOUT_CONSULTA) as d:
            page.click('xpath=//*[@id="btnExportar"]', no_wait_after=True)
        download = d.value
        arquivo = os.path.join(pasta, download.suggested_filename or "oc_data.xls")
        download.save_as(arquivo)
        browser.close()
    return arquivo


def tratar(arquivo):
    # PEDIDO LINX e OC são códigos: lidos como texto para manter os zeros à esquerda
    oc = pd.read_html(arquivo, header=0, converters={'PEDIDO/DOC.': str, 'OC': str, 'NF': str})[0]
    oc = oc[['PEDIDO/DOC.', 'NF', 'OC'] + COL_DATA].rename(columns={'PEDIDO/DOC.': 'PEDIDO LINX'})
    if oc.empty:
        sys.exit("Consulta sem linhas. Nada foi enviado.")
    for col in COL_DATA:
        oc[col] = pd.to_datetime(oc[col], format='mixed', dayfirst=True, errors='coerce').dt.tz_localize(None)
    oc['ULTIMA ATUALIZACAO'] = oc[COL_DATA].max(axis=1)
    oc = oc.rename(columns=COLS)
    for c in ['oc', 'pedido_linx', 'nf']:
        oc[c] = (oc[c].astype('string').str.strip().str.replace(r'\.0$', '', regex=True)
                   .replace({'': pd.NA, 'nan': pd.NA}))
    oc = oc[oc['oc'].notna()]
    # OC repetida: fica a linha com NF e, entre iguais, a atualização mais recente
    oc = (oc.assign(_nf=oc['nf'].notna())
            .sort_values(['_nf', 'ultima_atualizacao'], na_position='first')
            .drop_duplicates('oc', keep='last').drop(columns='_nf'))
    return oc[list(COLS.values())]


def _cab(extra=None):
    h = {"apikey": SUPABASE_KEY}
    if SUPABASE_KEY.startswith("eyJ"):                # chave legada (JWT)
        h["Authorization"] = f"Bearer {SUPABASE_KEY}"
    h.update(extra or {})
    return h


def padronizar(df):
    df = df.rename(columns={k: v for k, v in COLS.items() if k in df.columns})   # aceita a base antiga do PC (nomes originais)
    for c in ['oc', 'pedido_linx', 'nf']:
        df[c] = df[c].astype('string')
    for c in [v for v in COLS.values() if v not in ('oc', 'pedido_linx', 'nf')]:
        df[c] = pd.to_datetime(df[c], errors='coerce').astype('datetime64[us]')
    return df[list(COLS.values())]


def baixar_base():
    # usa a cópia do cache do GitHub se o arquivo no Supabase não mudou (economiza transferência)
    caminho = SUPABASE_ARQUIVO.split('/', 1)[1]
    local = cache_sb.copia_local(caminho)             # pode ser a última versão do projeto antigo
    b = cache_sb.baixar_bytes(SUPABASE_KEY, caminho)
    if b is None and local is None:                   # primeira vez: ainda não existe
        return semente_da_tabela()
    if b is None or local is None or local == b:
        return padronizar(pd.read_parquet(io.BytesIO(b if b is not None else local)))
    print("Juntando a base do Supabase com a cópia guardada no cache (histórico do projeto antigo).")
    atual, antiga = padronizar(pd.read_parquet(io.BytesIO(b))), padronizar(pd.read_parquet(io.BytesIO(local)))
    return pd.concat([atual, antiga[~antiga['oc'].isin(atual['oc'])]], ignore_index=True)


def semente_da_tabela():
    """Só na 1ª rodada: aproveita o histórico da antiga tabela public.oc_data, se ela ainda existir."""
    regs, inicio, passo = [], 0, 1000
    while True:
        r = requests.get(f"{SUPABASE_URL}/rest/v1/oc_data", timeout=120, params={"select": ",".join(COLS.values())},
                         headers=_cab({"Range": f"{inicio}-{inicio + passo - 1}"}))
        if not r.ok:
            break
        lote = r.json()
        regs += lote
        if len(lote) < passo:
            break
        inicio += passo
    if not regs:
        print("Base no Supabase ainda não existe; começando do zero.")
        return None
    print(f"Base inicial: {len(regs):,} OCs aproveitadas da antiga tabela oc_data.")
    return padronizar(pd.DataFrame(regs))


def subir_base(df, pasta):
    temp = os.path.join(pasta, "oc_data.parquet")
    df.to_parquet(temp, index=False, compression="zstd")
    with open(temp, "rb") as fh:
        r = requests.post(f"{SUPABASE_URL}/storage/v1/object/{SUPABASE_ARQUIVO}", data=fh, timeout=300,
                          headers=_cab({"Content-Type": "application/octet-stream", "x-upsert": "true"}))
    if not r.ok:
        sys.exit(f"Supabase: erro {r.status_code} ao subir a base: {r.text[:300]}")
    cache_sb.guardar(SUPABASE_KEY, SUPABASE_ARQUIVO.split('/', 1)[1], temp)
    print(f"Supabase: {len(df):,} OCs ({os.path.getsize(temp) / 1e6:.1f} MB) -> {SUPABASE_ARQUIVO}")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as pasta:
        novo = padronizar(tratar(extrair(pasta)))
        print(f"OC por data {data_inicio} a {hoje}: {len(novo):,} OCs | {novo['nf'].notna().sum():,} com NF | "
              f"última atualização {novo['ultima_atualizacao'].max():%d/%m %H:%M}")

        base = baixar_base()
        if base is None:
            final = novo
        else:
            # a extração nova prevalece sobre a base (datas e NF mais recentes)
            final = pd.concat([base[~base['oc'].isin(novo['oc'])], novo], ignore_index=True)
        final = padronizar(final).sort_values('inclusao_oc', kind='stable', na_position='last').reset_index(drop=True)
        print(f"Base: {len(final):,} OCs" + ("" if base is None else f" | {len(final) - len(base):+,} novas"))

        if base is not None and len(final) < len(base):
            sys.exit("Base final menor que a anterior; envio cancelado por segurança.")
        subir_base(final, pasta)
