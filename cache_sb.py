# ----------------------------------------------------------------------------
# Cache local dos arquivos do Supabase Storage, para economizar transferência (egress).
# No GitHub Actions a pasta .cache_sb é guardada entre as rodadas (actions/cache):
# antes de baixar, confere a "assinatura" do arquivo no Supabase (consulta de poucos bytes)
# e só baixa de novo se ele mudou. Depois de subir, guarda a cópia local.
# ----------------------------------------------------------------------------
import io
import json
import os

import pandas as pd
import requests

SUPABASE_URL = (os.environ.get('SUPABASE_URL') or 'https://yyzkjyxstooklojlvteb.supabase.co').rstrip('/')  # projeto novo: variável SUPABASE_URL no GitHub
BUCKET = 'relatorios'
PASTA = os.environ.get('CACHE_SB', '.cache_sb')


def _cab(key, extra=None):
    h = {'apikey': key}
    if key.startswith('eyJ'):
        h['Authorization'] = f'Bearer {key}'
    h.update(extra or {})
    return h


def _local(caminho):
    return os.path.join(PASTA, caminho.replace('/', os.sep))


def assinatura(key, caminho):
    """Versão do arquivo no Storage (etag/versão + tamanho), sem baixar o arquivo. None se não existir."""
    try:
        r = requests.get(f'{SUPABASE_URL}/storage/v1/object/info/{BUCKET}/{caminho}', headers=_cab(key), timeout=60)
        if r.status_code != 200:
            return None
        j = r.json()
        partes = [j.get('version'), j.get('etag'), j.get('last_modified') or j.get('updated_at'), j.get('size')]
        if isinstance(j.get('metadata'), dict):
            partes += [j['metadata'].get('eTag'), j['metadata'].get('size')]
        s = '|'.join(str(p) for p in partes if p not in (None, ''))
        return s or None
    except Exception:
        return None


def baixar_bytes(key, caminho):
    """Bytes do arquivo (do cache se não mudou). None se o arquivo não existir no Supabase."""
    arq, sig_arq = _local(caminho), _local(caminho) + '.sig'
    sig = assinatura(key, caminho)
    if sig and os.path.exists(arq) and os.path.exists(sig_arq) and open(sig_arq).read() == sig:
        print(f'  cache: {caminho} (sem baixar)')
        return open(arq, 'rb').read()
    r = requests.get(f'{SUPABASE_URL}/storage/v1/object/{BUCKET}/{caminho}', headers=_cab(key), timeout=600)
    if r.status_code in (400, 404):
        return None
    r.raise_for_status()
    _gravar(caminho, r.content, sig)
    print(f'  baixado: {caminho} ({len(r.content) / 1e6:.1f} MB)')
    return r.content


def copia_local(caminho):
    """Cópia guardada no cache do GitHub, mesmo que o arquivo não exista (ou seja outro) no Supabase.
    Serve para não perder o histórico na troca de projeto: o cache ainda tem a última versão do projeto antigo."""
    arq = _local(caminho)
    return open(arq, 'rb').read() if os.path.exists(arq) else None


def baixar_parquet(key, caminho):
    b = baixar_bytes(key, caminho)
    return None if b is None else pd.read_parquet(io.BytesIO(b))


def guardar(key, caminho, dados):
    """Chamar logo depois de subir o arquivo: guarda a cópia local com a assinatura nova."""
    if isinstance(dados, str):
        dados = open(dados, 'rb').read()
    _gravar(caminho, dados, assinatura(key, caminho))


def _gravar(caminho, dados, sig):
    arq = _local(caminho)
    os.makedirs(os.path.dirname(arq), exist_ok=True)
    with open(arq, 'wb') as f:
        f.write(dados)
    with open(arq + '.sig', 'w') as f:
        f.write(sig or '')


def tabela_cacheada(nome, sig, carregar):
    """DataFrame guardado localmente enquanto a assinatura (ex.: versão do ciclo) não mudar."""
    arq = os.path.join(PASTA, '_tabelas', nome + '.parquet')
    if sig and os.path.exists(arq) and os.path.exists(arq + '.sig') and open(arq + '.sig').read() == sig:
        print(f'  cache: {nome} (sem baixar)')
        return pd.read_parquet(arq)
    df = carregar()
    try:
        os.makedirs(os.path.dirname(arq), exist_ok=True)
        df.to_parquet(arq, index=False)
        with open(arq + '.sig', 'w') as f:
            f.write(sig or '')
    except Exception as e:                       # cache é só economia: se falhar, segue
        print(f'  aviso: não guardei {nome} no cache ({e})')
    return df
