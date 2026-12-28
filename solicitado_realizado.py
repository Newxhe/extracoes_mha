# ----------------------------------------------------------------------------
# Solicitado x Realizado — versão GitHub Actions (tudo a partir do Supabase)
#
# Entradas (Supabase):
#   public.demanda          -> demanda dos ciclos (o mais recente é o atual) (enviada pela Torre, já 1 linha por OC + SKU)
#   public.demanda_pedidos  -> loja e transportadora de cada OC (aba Pedidos do W##.xlsx)
#   Storage relatorios/transacoes/transacoes.parquet  -> separado (Saída - Separação OC)
#   Storage relatorios/oc_data/oc_data.parquet        -> datas e NF da OC
# Saídas (Storage relatorios/solicitado_realizado/), as mesmas que a Torre lia do Drive:
#   Solicitado_x_Realizado_Analitico.parquet  (1 linha por OC + SKU)
#   Solicitado_x_Realizado_Resumido.parquet   (1 linha por OC)
#   Lojas_HIST.parquet                        (acumula os ciclos; o ciclo atual é substituído)
#   Lojas_Calendario.parquet                  (dia padrão de expedição por loja + transportadora)
#   ciclos/C##_Analitico|Resumido.parquet     (últimos 8 ciclos, para o seletor de ciclo da Torre) + ciclos/Ciclos.parquet
#
# Credencial: SUPABASE_SERVICE_KEY (GitHub > Settings > Secrets and variables > Actions)
# ----------------------------------------------------------------------------
import io
import os
import sys

import numpy as np
import pandas as pd
import requests

import cache_sb

SUPABASE_URL = (os.environ.get('SUPABASE_URL') or 'https://yyzkjyxstooklojlvteb.supabase.co').rstrip('/')  # projeto novo: variável SUPABASE_URL no GitHub
BUCKET = 'relatorios'
SAIDA = 'solicitado_realizado/'
ORDEM_DIAS = ['QUINTA', 'SEXTA', 'SEGUNDA', 'TERÇA', 'QUARTA']
AGORA = pd.Timestamp.now(tz='America/Sao_Paulo').tz_localize(None).floor('s')

KEY = os.environ.get('SUPABASE_SERVICE_KEY', '').strip()
if not KEY:
    sys.exit('Variável de ambiente SUPABASE_SERVICE_KEY não definida (configure em GitHub > Secrets).')


def cab(extra=None):
    h = {'apikey': KEY}
    if KEY.startswith('eyJ'):
        h['Authorization'] = f'Bearer {KEY}'
    h.update(extra or {})
    return h


def rest(tabela, params, pagina=1000, max_paginas=1000):
    """Lê uma tabela inteira do PostgREST, de 1000 em 1000 linhas (limit/offset)."""
    linhas = []
    for n in range(max_paginas):
        r = requests.get(f'{SUPABASE_URL}/rest/v1/{tabela}', timeout=120, headers=cab(),
                         params={**params, 'limit': pagina, 'offset': n * pagina})
        r.raise_for_status()
        lote = r.json()
        linhas += lote
        if len(lote) < pagina:
            return linhas
    sys.exit(f'{tabela}: passou de {max_paginas * pagina:,} linhas; leitura interrompida por segurança.')


def baixar(caminho, obrigatorio=True):
    # usa a cópia do cache do GitHub se o arquivo no Supabase não mudou (economiza transferência)
    df = cache_sb.baixar_parquet(KEY, caminho)
    if df is None and caminho.endswith('Lojas_HIST.parquet'):     # troca de projeto: usa o histórico guardado no cache
        local = cache_sb.copia_local(caminho)
        if local is not None:
            print(f'  {caminho}: usando a cópia do cache (histórico do projeto antigo)')
            df = pd.read_parquet(io.BytesIO(local))
    if df is None and obrigatorio:
        sys.exit(f'Arquivo {caminho} não encontrado no Supabase.')
    return df


def subir(df, nome):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    r = requests.post(f'{SUPABASE_URL}/storage/v1/object/{BUCKET}/{SAIDA}{nome}', data=buf.getvalue(), timeout=300,
                      headers=cab({'Content-Type': 'application/octet-stream', 'x-upsert': 'true'}))
    if not r.ok:
        sys.exit(f'Erro {r.status_code} ao subir {nome}: {r.text[:300]}')
    if nome == 'Lojas_HIST.parquet':                  # é lido de volta na próxima rodada: guarda no cache
        cache_sb.guardar(KEY, SAIDA + nome, buf.getvalue())
    print(f'  {nome}: {len(df):,} linhas ({len(buf.getvalue()) / 1e6:.1f} MB)')


# ----------------------------------------------------------------------------
# 1. Ciclos no Supabase (o mais recente é o "atual"; os anteriores ficam consultáveis na Torre)
# ----------------------------------------------------------------------------
MAX_CICLOS = 8
r = requests.post(f'{SUPABASE_URL}/rest/v1/rpc/resumo_ciclos', headers=cab({'Content-Type': 'application/json'}), json={}, timeout=120)
r.raise_for_status()
RESUMO_CICLOS = {c['ciclo']: c for c in r.json()}
CICLOS = [c['ciclo'] for c in sorted(r.json(), key=lambda c: c.get('atualizado') or '', reverse=True)][:MAX_CICLOS]
if not CICLOS:
    sys.exit('Nenhuma demanda no Supabase: envie a demanda pela Torre (Demanda do Ciclo).')
print('Ciclos:', ', '.join(CICLOS), '· atual:', CICLOS[0])

# bases comuns a todos os ciclos (baixadas uma vez só)
TR = baixar('transacoes/transacoes.parquet')
TR = TR[TR['tipo_descricao'].astype(str).str.contains('Separação OC', case=False, na=False)].drop_duplicates()
TR['OC'] = TR['doc'].astype(str).str.strip().str.replace(r'\.0$', '', regex=True)
TR['SKU'] = TR['produto'].astype(str).str.strip().str.split(' ').str[0]
OCD = baixar('oc_data/oc_data.parquet')
OCD['oc'] = OCD['oc'].astype(str).str.strip()
OCD = OCD.sort_values('ultima_atualizacao').drop_duplicates('oc', keep='last')
OCD = OCD.rename(columns={'oc': 'OC', 'nf': 'NF', 'inclusao_oc': 'Inclusão da OC', 'geracao_separacao': 'Geração da Separação',
                          'fim_separacao': 'Fim da Separação', 'fim_conferencia': 'Fim da Conferência',
                          'ultima_atualizacao': 'Última Atualização OC'}).drop(columns=['pedido_linx'], errors='ignore')
OCD['NF'] = OCD['NF'].astype('string').str.strip().replace('', pd.NA)


def calcular(CICLO):
    """Solicitado x Realizado de um ciclo: devolve (analítico por OC + SKU, resumo por OC)."""
    # demanda do ciclo: só lê de novo do banco se o ciclo mudou (envio de arquivo ou edição na Torre)
    rc = RESUMO_CICLOS.get(CICLO, {})
    sig_ciclo = f"{rc.get('atualizado')}|{rc.get('linhas')}|{rc.get('pecas')}"
    dem = cache_sb.tabela_cacheada(f'demanda_{CICLO}', sig_ciclo, lambda: pd.DataFrame(rest('demanda', {
        'select': 'loja,oc,sku,descricao,qtde_sol,data_inclusao,picking,expedicao,pedido,modalidade,cx_mst,expedicao_dh,prioridade',
        'ciclo': f'eq.{CICLO}', 'order': 'id'})))
    dem['data_inclusao'] = pd.to_datetime(dem['data_inclusao'], errors='coerce')
    for c in ('expedicao_dh', 'prioridade'):
        if c not in dem.columns: dem[c] = None
    dem['expedicao_dh'] = pd.to_datetime(dem['expedicao_dh'], errors='coerce')
    solicitado = dem.rename(columns={'loja': 'Loja', 'oc': 'OC', 'sku': 'SKU', 'descricao': 'Descrição', 'qtde_sol': 'Qtde Sol.',
                                     'data_inclusao': 'Data Inclusão', 'picking': 'Picking', 'expedicao': 'Expedição',
                                     'pedido': 'Pedido', 'modalidade': 'Modalidade', 'cx_mst': 'Cx Mst.',
                                     'expedicao_dh': 'Hora de Corte', 'prioridade': 'Prioridade'})
    solicitado['OC'] = solicitado['OC'].astype(str).str.strip()
    solicitado['SKU'] = solicitado['SKU'].astype(str).str.strip()
    solicitado['Expedição'] = solicitado['Expedição'].astype(str).str.strip().str.upper()
    solicitado['Picking'] = solicitado['Picking'].fillna('Cadastrar picking')

    # dias de expedição: a QUINTA é a quinta-feira da última inclusão de OC; os outros seguem em dias úteis
    ultinc = solicitado['Data Inclusão'].max().normalize()
    quinta = ultinc + pd.Timedelta(days=(3 - ultinc.weekday()) % 7)
    SEMANA = dict(zip(ORDEM_DIAS, [quinta, quinta + pd.Timedelta(days=1)] + [quinta + pd.Timedelta(days=d) for d in (4, 5, 6)]))

    ped = cache_sb.tabela_cacheada(f'pedidos_{CICLO}', sig_ciclo, lambda: pd.DataFrame(
        rest('demanda_pedidos', {'select': 'oc,cod_loja,nome_loja,transportadora', 'ciclo': f'eq.{CICLO}', 'order': 'oc'}),
        columns=['oc', 'cod_loja', 'nome_loja', 'transportadora']).astype('string'))
    ped = ped.rename(columns={'oc': 'OC', 'cod_loja': 'Cod Loja', 'nome_loja': 'Nome Loja', 'transportadora': 'Transportadora'})
    if ped.empty:
        print('Aviso: sem a aba Pedidos deste ciclo no Supabase (loja e transportadora ficam genéricas). '
              'Reenvie o W##.xlsx pela Torre para preencher.')
    solicitado = solicitado.merge(ped, on='OC', how='left')
    solicitado['Cod Loja'] = solicitado['Cod Loja'].fillna(solicitado['Loja'].astype(str))
    solicitado['Nome Loja'] = solicitado['Nome Loja'].fillna('Loja ' + solicitado['Loja'].astype(str))
    solicitado['Transportadora'] = solicitado['Transportadora'].replace('', np.nan).fillna('Sem transportadora')
    # layout novo (Orders_C##): a data/hora de corte vem do arquivo; layout antigo (W##): dia da semana do ciclo
    solicitado['Data Expedição'] = solicitado['Hora de Corte'].dt.normalize().fillna(solicitado['Expedição'].map(SEMANA))
    solicitado['Prioridade'] = solicitado['Prioridade'].astype('string').str.strip().str.upper().replace({'': pd.NA})
    solicitado['Prioridade'] = solicitado['Prioridade'].map(lambda p: p if pd.isna(p) or not str(p).isdigit() else f'P{p}').fillna('Sem prioridade')
    if solicitado['Hora de Corte'].notna().any():
        print(f'Ciclo {CICLO} · cortes:', sorted({f'{v:%d/%m %H:%M}' for v in solicitado['Hora de Corte'].dropna().unique()}))
    else:
        print(f'Ciclo {CICLO} · dias de expedição:', {k: f'{v:%d/%m}' for k, v in SEMANA.items()})
    print(f"Solicitado: {solicitado['Qtde Sol.'].sum():,.0f} un. · {solicitado['OC'].nunique():,} OCs · {len(solicitado):,} linhas OC + SKU")

    # ----------------------------------------------------------------------------
    # 2. Transações (realizado = Saída - Separação OC)
    # ----------------------------------------------------------------------------
    tr = TR[TR['OC'].isin(set(solicitado['OC']))]
    realizado = tr.groupby(['OC', 'SKU'], as_index=False).agg(
        **{'Qtde Separada': ('qtde_movim', 'sum'), 'Primeira Separação': ('data', 'min'),
           'Última Separação': ('data', 'max'), 'Separadores': ('usuario', 'nunique')})

    # ----------------------------------------------------------------------------
    # 3. Solicitado x Realizado (mesma regra do solicitado_realizado.py)
    # ----------------------------------------------------------------------------
    sr = solicitado.merge(realizado, on=['OC', 'SKU'], how='left')
    sr['Qtde Separada'] = sr['Qtde Separada'].fillna(0).astype(float)
    sr['Separadores'] = sr['Separadores'].fillna(0).astype(int)
    sr['Demanda Não Separada'] = (sr['Qtde Sol.'] - sr['Qtde Separada']).clip(lower=0)
    sr['Separado a Mais'] = (sr['Qtde Separada'] - sr['Qtde Sol.']).clip(lower=0)
    sr['% Atendido'] = np.where(sr['Qtde Sol.'] > 0, np.minimum(sr['Qtde Separada'] / sr['Qtde Sol.'], 1), 0)
    sr['Situação da Linha'] = np.select([sr['Qtde Separada'] >= sr['Qtde Sol.'], sr['Qtde Separada'] > 0],
                                        ['Separado total', 'Separado parcial'], 'Não separado')

    sr = sr.merge(OCD, on='OC', how='left')

    sr['Status da OC'] = np.select(
        [sr['NF'].notna(), sr['Fim da Conferência'].notna(), sr['Fim da Separação'].notna(),
         sr['Geração da Separação'].notna(), sr['Inclusão da OC'].notna()],
        ['Faturado', 'Fim da conferência', 'Fim da separação', 'Geração da separação', 'Inclusão da OC'], 'Não gerado')
    sr['Corte'] = np.where(sr['Fim da Separação'].notna(), sr['Demanda Não Separada'], 0)
    sr['Pendente a Separar'] = sr['Demanda Não Separada'] - sr['Corte']
    hoje = AGORA.normalize()
    sr['Prazo'] = np.select([sr['Demanda Não Separada'] == 0, sr['Corte'] > 0,
                             sr['Hora de Corte'].notna() & (sr['Hora de Corte'] < AGORA), sr['Data Expedição'] < hoje,
                             sr['Data Expedição'] == hoje],
                            ['Atendido', 'Corte', 'Pendente atrasado', 'Pendente atrasado', 'Pendente para hoje'], 'Pendente no prazo')
    sr['Horas até o Corte'] = ((sr['Hora de Corte'] - AGORA).dt.total_seconds() / 3600).round(1)
    horas = lambda a, b: ((sr[b] - sr[a]).dt.total_seconds() / 3600).round(1)
    sr['Horas Inclusão → Geração'] = horas('Inclusão da OC', 'Geração da Separação')
    sr['Horas Geração → Fim Separação'] = horas('Geração da Separação', 'Fim da Separação')
    sr['Horas Fim Separação → Conferência'] = horas('Fim da Separação', 'Fim da Conferência')
    sr['Ciclo'] = CICLO
    sr['Atualização'] = AGORA

    COLS = ['Ciclo', 'Loja', 'Cod Loja', 'Nome Loja', 'Transportadora', 'OC', 'Pedido', 'Modalidade', 'SKU', 'Descrição', 'Picking',
            'Prioridade', 'Expedição', 'Data Expedição', 'Hora de Corte', 'Horas até o Corte', 'Data Inclusão', 'Qtde Sol.', 'Qtde Separada', 'Demanda Não Separada', 'Pendente a Separar',
            'Corte', 'Separado a Mais', '% Atendido', 'Situação da Linha', 'Prazo', 'Status da OC', 'NF', 'Inclusão da OC',
            'Geração da Separação', 'Primeira Separação', 'Última Separação', 'Fim da Separação', 'Fim da Conferência',
            'Última Atualização OC', 'Horas Inclusão → Geração', 'Horas Geração → Fim Separação',
            'Horas Fim Separação → Conferência', 'Separadores', 'Cx Mst.', 'Atualização']
    sr = sr[[c for c in COLS if c in sr.columns]].sort_values(['Data Expedição', 'OC', 'SKU']).reset_index(drop=True)

    assert sr['Qtde Sol.'].sum() == solicitado['Qtde Sol.'].sum()
    assert abs(sr['Qtde Sol.'].sum() - sr['Qtde Separada'].sum() + sr['Separado a Mais'].sum() - sr['Demanda Não Separada'].sum()) < 1e-6
    print(f"Separado: {sr['Qtde Separada'].sum():,.0f} · Não separado: {sr['Demanda Não Separada'].sum():,.0f} "
          f"(pendente {sr['Pendente a Separar'].sum():,.0f} + corte {sr['Corte'].sum():,.0f})")

    # ----------------------------------------------------------------------------
    # 4. Resumo por OC
    # ----------------------------------------------------------------------------
    SOMAS = {'Qtde Sol.': 'sum', 'Qtde Separada': 'sum', 'Demanda Não Separada': 'sum', 'Pendente a Separar': 'sum', 'Corte': 'sum'}
    resumido = (sr.groupby(['Loja', 'OC'], as_index=False)
                  .agg(**{k: (k, v) for k, v in SOMAS.items()},
                       **{'SKUs': ('SKU', 'nunique'), 'Cod Loja': ('Cod Loja', 'first'), 'Nome Loja': ('Nome Loja', 'first'),
                          'Transportadora': ('Transportadora', 'first'), 'Expedição': ('Expedição', 'first'),
                          'Data Expedição': ('Data Expedição', 'first'), 'Hora de Corte': ('Hora de Corte', 'first'),
                          'Horas até o Corte': ('Horas até o Corte', 'first'), 'Prioridade': ('Prioridade', 'first'), 'Status da OC': ('Status da OC', 'first'), 'NF': ('NF', 'first'),
                          'Inclusão da OC': ('Inclusão da OC', 'first'), 'Geração da Separação': ('Geração da Separação', 'first'),
                          'Primeira Separação': ('Primeira Separação', 'min'), 'Última Separação': ('Última Separação', 'max'),
                          'Fim da Separação': ('Fim da Separação', 'first'), 'Fim da Conferência': ('Fim da Conferência', 'first')}))
    resumido['% Atendido'] = np.where(resumido['Qtde Sol.'] > 0,
                                      (resumido['Qtde Sol.'] - resumido['Demanda Não Separada']) / resumido['Qtde Sol.'], 0)
    resumido = resumido.sort_values(['Hora de Corte', 'Data Expedição', 'Demanda Não Separada'], ascending=[True, True, False])
    resumido.insert(0, 'Ciclo', CICLO)
    resumido['Situação da OC'] = np.select([resumido['Demanda Não Separada'] == 0, resumido['Qtde Separada'] > 0],
                                           ['Separada total', 'Separada parcial'], 'Não separada')
    resumido['Prazo'] = np.select([resumido['Demanda Não Separada'] == 0, resumido['Pendente a Separar'] == 0,
                                   resumido['Hora de Corte'].notna() & (resumido['Hora de Corte'] < AGORA),
                                   resumido['Data Expedição'] < hoje, resumido['Data Expedição'] == hoje],
                                  ['Atendido', 'Corte', 'Pendente atrasado', 'Pendente atrasado', 'Pendente para hoje'], 'Pendente no prazo')
    resumido['Atualização'] = AGORA
    return sr, resumido


RESULTADOS = {}
for c in CICLOS:
    print(f'--- {c} ---')
    RESULTADOS[c] = calcular(c)
CICLO = CICLOS[0]
sr, resumido = RESULTADOS[CICLO]

# ----------------------------------------------------------------------------
# 5. Lojas: histórico por ciclo + calendário (dia padrão de expedição)
# ----------------------------------------------------------------------------
CH_LOJA = ['Cod Loja', 'Nome Loja', 'Transportadora']
agora_lojas = (resumido.groupby(['Ciclo'] + CH_LOJA + ['Expedição', 'Data Expedição'], as_index=False)
                       .agg(**{'OCs': ('OC', 'nunique'), 'Qtde Sol.': ('Qtde Sol.', 'sum'),
                               'Qtde Separada': ('Qtde Separada', 'sum'), 'Demanda Não Separada': ('Demanda Não Separada', 'sum')}))
agora_lojas['Atualização'] = AGORA
hist = baixar(SAIDA + 'Lojas_HIST.parquet', obrigatorio=False)
hist_lojas = agora_lojas if hist is None else pd.concat([hist[hist['Ciclo'] != CICLO], agora_lojas], ignore_index=True)
hist_lojas = hist_lojas.sort_values(['Ciclo', 'Cod Loja', 'Transportadora', 'Data Expedição']).reset_index(drop=True)

DIAS_CAL = ['QUINTA', 'SEXTA', 'SÁBADO', 'DOMINGO', 'SEGUNDA', 'TERÇA', 'QUARTA']
ciclos_dia = hist_lojas.groupby(CH_LOJA + ['Expedição']).agg(ciclos=('Ciclo', 'nunique'), pecas=('Qtde Sol.', 'sum')).reset_index()
cal = ciclos_dia.pivot_table(index=CH_LOJA, columns='Expedição', values='ciclos', fill_value=0)
cal = cal.reindex(columns=[d for d in DIAS_CAL if d in cal.columns]).astype(int)
padrao = ciclos_dia.sort_values(['ciclos', 'pecas'], ascending=False).drop_duplicates(CH_LOJA).set_index(CH_LOJA)
tot = hist_lojas.groupby(CH_LOJA).agg(**{'Ciclos Observados': ('Ciclo', 'nunique'), 'Último Ciclo': ('Ciclo', 'max'),
                                         'OCs no Histórico': ('OCs', 'sum'), 'Peças no Histórico': ('Qtde Sol.', 'sum')})
ultimo = hist_lojas.merge(tot['Último Ciclo'].reset_index(), on=CH_LOJA)
ultimo = (ultimo[ultimo['Ciclo'] == ultimo['Último Ciclo']].groupby(CH_LOJA)['Expedição']
                .agg(lambda x: ' / '.join(d for d in DIAS_CAL if d in set(x))))
calendario = tot.join(padrao[['Expedição', 'ciclos']].rename(columns={'Expedição': 'Dia Padrão', 'ciclos': 'Ciclos no Dia Padrão'}))
calendario['% no Dia Padrão'] = (calendario['Ciclos no Dia Padrão'] / calendario['Ciclos Observados']).round(4)
calendario['Dias no Último Ciclo'] = ultimo
calendario['Dias Usados'] = cal.apply(lambda r: ' / '.join(d for d in cal.columns if r[d] > 0), axis=1)
calendario['Confiança'] = np.select(
    [calendario['Ciclos Observados'] < 3, calendario['% no Dia Padrão'] >= 0.8, calendario['% no Dia Padrão'] >= 0.5],
    ['Pouco histórico', 'Alta', 'Média'], 'Baixa')
calendario = calendario.join(cal.add_prefix('Ciclos ')).reset_index()
calendario['Atualização'] = AGORA

# ----------------------------------------------------------------------------
# 6. Envio para o Storage (substitui os arquivos)
# ----------------------------------------------------------------------------
print(f'Enviando para {BUCKET}/{SAIDA}:')
subir(sr, 'Solicitado_x_Realizado_Analitico.parquet')
subir(resumido, 'Solicitado_x_Realizado_Resumido.parquet')
subir(hist_lojas, 'Lojas_HIST.parquet')
subir(calendario, 'Lojas_Calendario.parquet')

# ciclos (atual e anteriores) para a Torre escolher no seletor de ciclo
print(f'Ciclos em {BUCKET}/{SAIDA}ciclos/:')
for c, (a, rs) in RESULTADOS.items():
    subir(a, f'ciclos/{c}_Analitico.parquet')
    subir(rs, f'ciclos/{c}_Resumido.parquet')
lista = pd.DataFrame([{'Ciclo': c, 'OCs': rs['OC'].nunique(), 'Qtde Sol.': float(rs['Qtde Sol.'].sum()),
                       'Qtde Separada': float(rs['Qtde Separada'].sum()), 'Demanda Não Separada': float(rs['Demanda Não Separada'].sum()),
                       'Primeira Expedição': rs['Data Expedição'].min(), 'Última Expedição': rs['Data Expedição'].max(),
                       'Atual': c == CICLO, 'Atualização': AGORA} for c, (a, rs) in RESULTADOS.items()])
subir(lista, 'ciclos/Ciclos.parquet')
