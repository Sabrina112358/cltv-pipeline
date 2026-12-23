# =============================================================================
# Pipeline da base CLTV (por parceiro)
#   - sql/staging.sql (DIM + FATO mensal, sem filtro de vigência, carga por ano)
#   - leitura via connectorx em Arrow (sem passar por pandas)
#   - transformação em cltv_v2_transform.transform_chunk
#   - consolidação em streaming (sink_csv), sem carregar tudo na RAM
# Mantém: CSV por parceiro e CSV mestre com os mesmos nomes de antes.
# =============================================================================
import os
import time
import shutil
import datetime
import traceback
import json

import polars as pl
import connectorx as cx
import pyodbc
from dateutil.relativedelta import relativedelta

from cltv.transform import transform_chunk

# --- Configuração -----------------------------------------------------------
# Tudo que é sensível (conexões, caminhos, bancos, parceiros) vem do config.json
# (fora do git) ou de variáveis de ambiente. Veja config.example.json.
CONFIG_PATH = os.environ.get("CLTV_CONFIG", "config.json")
with open(CONFIG_PATH, encoding="utf-8") as _f:
    CFG = json.load(_f)

CONN_STR_PYODBC = os.environ.get("CLTV_CONN_PYODBC", CFG["conexoes"]["pyodbc"])
CONN_STR_CX = os.environ.get("CLTV_CONN_CX", CFG["conexoes"]["connectorx"])
CONN_STR_CX_CLAIMS = os.environ.get("CLTV_CONN_CX_CLAIMS", CFG["conexoes"]["connectorx_claims"])
BASE_OUTPUT = os.environ.get("CLTV_OUTPUT_DIR", CFG["output_dir"])
OUTPUT_DIR_DATA = os.path.join(BASE_OUTPUT, "DATA_FINAL")
OUTPUT_DIR_CANCELS = os.path.join(BASE_OUTPUT, "HISTORICO_CANCELS")

STAGING_SQL = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sql", "staging.sql")

# Limites de linhas expandidas estimadas por parceiro (calibrar com o log real)
LIMITE_ANUAL = CFG.get("limites", {}).get("anual", 15_000_000)
LIMITE_MENSAL = CFG.get("limites", {}).get("mensal", 60_000_000)
DEDUP_POR_PRODUTO = set(CFG.get("parceiros_dedup_por_produto", []))
# Parceiros grandes: staging e processamento um ano de assinatura por vez
ANO_A_ANO = set(CFG.get("parceiros_ano_a_ano", []))
TABELA_DIM_PRODUTO = CFG.get("tabela_dim_produto", "TB_DIM_PROD_ATUARIAL")


def read_sql(conn_str, query):
    """connectorx -> Arrow -> Polars (sem a cópia intermediária em pandas)."""
    return pl.from_arrow(cx.read_sql(conn_str, query, return_type="arrow"))


# --- 1. Staging ----------------------------------------------------------------
def _sql_com_bancos(script):
    for marcador, valor in CFG["bancos"].items():
        script = script.replace("{" + marcador + "}", valor)
    return script


def table_temp(PARCEIRO, ini=19000101, fim=99991231, max_retries=3, retry_delay=60):
    """Staging do parceiro só para assinaturas entre ini e fim (AAAAMMDD)."""
    script = _sql_com_bancos(open(STAGING_SQL, encoding="utf-8").read())
    for attempt in range(1, max_retries + 1):
        conn = None
        try:
            print(f"\n[INFO] Staging {PARCEIRO} {ini}-{fim} (tentativa {attempt}/{max_retries})...")
            # autocommit=True: cada INSERT anual faz commit e o log não acumula a carga inteira
            conn = pyodbc.connect(CONN_STR_PYODBC, autocommit=True)
            cursor = conn.cursor()
            cursor.execute(script, (PARCEIRO, int(ini), int(fim), PARCEIRO, int(ini), int(fim)))
            while cursor.nextset():   # consome todos os resultados do lote
                pass
            print(f"[SUCCESS] Staging concluído para {PARCEIRO}.")
            return
        except Exception as e:
            if attempt < max_retries:
                print(f"[WARNING] Erro ({e}). Nova tentativa em {retry_delay}s...")
                time.sleep(retry_delay)
            else:
                raise
        finally:
            if conn:
                conn.close()


def limpar_staging():
    """Apaga as tabelas de staging para liberar espaço no banco de apoio."""
    conn = pyodbc.connect(CONN_STR_PYODBC, autocommit=True)
    try:
        cur = conn.cursor()
        for t in ("TEMP_CLTV_DIM", "TEMP_CLTV_FATO", "TEMP_CLAIMS"):
            cur.execute(f"IF OBJECT_ID('{t}', 'U') IS NOT NULL DROP TABLE {t};")
    finally:
        conn.close()


def janelas_de_staging(PARCEIRO):
    """Parceiro normal: uma janela com todo o histórico.
    Parceiro em ANO_A_ANO: uma janela por ano de assinatura, do primeiro ao último."""
    if PARCEIRO not in ANO_A_ANO:
        return [(19000101, 99991231)]
    q = _sql_com_bancos("""
        SELECT MIN(A.CertificadoDataAssinatura), MAX(A.CertificadoDataAssinatura)
        FROM {DB_ORIGEM}.dbo.Certificado A (NOLOCK)
        INNER JOIN {DB_ORIGEM}.dbo.Parceiro D (NOLOCK) ON A.parceiroid = D.ParceiroId
        WHERE D.ParceiroDescricaoPadronizada = ? AND A.CertificadoDataAssinatura > 19000101""")
    conn = pyodbc.connect(CONN_STR_PYODBC)
    try:
        ini, fim = conn.cursor().execute(q, (PARCEIRO,)).fetchone()
    finally:
        conn.close()
    if ini is None:
        return []
    ano_fim = min(int(fim) // 10000, datetime.date.today().year)
    return [(ano * 10000 + 101, ano * 10000 + 1231) for ano in range(int(ini) // 10000, ano_fim + 1)]


def analyze_complexity():
    """Estima as linhas que a expansão vai gerar (certificado × meses até o evento),
    e não as linhas da tabela SQL, que é o que de fato consome memória."""
    q = """
    SELECT
      MIN(CertificadoDataAssinatura) AS min_date,
      SUM(CAST(
          ( (fim / 10000) * 12 + (fim / 100) % 100 )
        - ( (CertificadoDataAssinatura / 10000) * 12 + (CertificadoDataAssinatura / 100) % 100 ) + 1
        AS BIGINT)) AS linhas_estimadas
    FROM (
      SELECT CertificadoDataAssinatura,
             CASE WHEN ISNULL(CertificadoDataCancelamento, CertificadoVigenciaFim) < hoje
                  THEN ISNULL(CertificadoDataCancelamento, CertificadoVigenciaFim) ELSE hoje END AS fim
      FROM TEMP_CLTV_DIM
      CROSS JOIN (SELECT CAST(CONVERT(char(8), GETDATE(), 112) AS INT) AS hoje) h
      WHERE CertificadoDataAssinatura > 19000101
    ) x
    """
    row = read_sql(CONN_STR_CX, q).row(0)
    min_date = str(row[0]) if row[0] else None
    linhas = int(row[1] or 0)
    if linhas > LIMITE_MENSAL:
        modo = "HIGH"
    elif linhas > LIMITE_ANUAL:
        modo = "MEDIUM"
    else:
        modo = "LOW"
    print(f"[INFO] Linhas expandidas estimadas: {linhas:,} -> {modo} | início {min_date}")
    return modo, min_date


# --- 2. Carga + transformação de um chunk --------------------------------------
def process_chunk(PARCEIRO, ini, fim):
    dim = read_sql(CONN_STR_CX, f"""
        SELECT * FROM TEMP_CLTV_DIM WHERE CertificadoDataAssinatura BETWEEN {ini} AND {fim}""")
    if dim.is_empty():
        return pl.DataFrame(), pl.DataFrame()
    fato = read_sql(CONN_STR_CX, f"""
        SELECT F.* FROM TEMP_CLTV_FATO F
        WHERE F.CertificadoSID IN (SELECT CertificadoSID FROM TEMP_CLTV_DIM
                                   WHERE CertificadoDataAssinatura BETWEEN {ini} AND {fim})""")
    df_sin = read_sql(CONN_STR_CX_CLAIMS, f"""
        SELECT ContratoVenda, CertificadoName, ProdutoAtuarialDescricao,
               DataInsercaoSinistro, SinistroEventoValor
        FROM TEMP_CLAIMS WHERE CertificadoDataAssinatura BETWEEN {ini} AND {fim}""")

    df = (dim.join(fato, on="CertificadoSID", how="left")
             .with_columns((pl.col("AnoMes") * 100 + 1).alias("DataCompetencia"))
             .drop(["AnoMes", "CertificadoSID"]))
    del dim, fato
    return transform_chunk(df, df_sin, dedup_por_produto=PARCEIRO in DEDUP_POR_PRODUTO)


# --- 3. Orquestrador ------------------------------------------------------------
def _periodos(modo, start_dt, fim_janela=99991231):
    """Lotes de processamento dentro de uma janela de staging."""
    limite = min(datetime.datetime.now(),
                 datetime.datetime.strptime(str(min(int(fim_janela), 99991231)), "%Y%m%d"))
    if modo == "LOW":
        yield start_dt.strftime("%Y%m%d"), start_dt.strftime("%Y%m%d"), str(fim_janela)
        return
    passo = relativedelta(months=1) if modo == "HIGH" else relativedelta(years=1)
    cur = start_dt.replace(day=1)
    while cur <= limite:
        nxt = cur + passo
        fim = min(int((nxt - datetime.timedelta(days=1)).strftime("%Y%m%d")), int(fim_janela))
        yield cur.strftime("%Y%m%d"), cur.strftime("%Y%m%d"), str(fim)
        cur = nxt


def carregar_depara_produto():
    """De-para de produto (ex.: TipoProduto). Lido uma vez e aplicado em cada parceiro."""
    df_prod = read_sql(CONN_STR_CX, f"SELECT * FROM {TABELA_DIM_PRODUTO}")
    dup = df_prod.group_by("ProdutoAtuarialDescricao").len().filter(pl.col("len") > 1)
    if dup.height:
        # um produto repetido no de-para duplicaria linhas (e contagens) no CSV
        raise ValueError(f"De-para com produto repetido: {dup['ProdutoAtuarialDescricao'].to_list()[:10]}")
    return df_prod


def run_smart_batch(PARCEIRO, df_prod):
    print(f"\n{'=' * 60}\n[START] PROCESSANDO PARCEIRO: {PARCEIRO}\n{'=' * 60}")
    temp_folder = os.path.join(os.path.curdir, f"temp_{PARCEIRO}")
    os.makedirs(temp_folder, exist_ok=True)
    try:
        janelas = janelas_de_staging(PARCEIRO)
        if len(janelas) > 1:
            print(f"[MODE] Ano a ano: {len(janelas)} janelas de staging")
        for j_ini, j_fim in janelas:
            table_temp(PARCEIRO, j_ini, j_fim)
            modo, min_date = analyze_complexity()
            if min_date is None:
                print(f"  -> {j_ini}-{j_fim}: sem certificados")
                continue
            start_dt = datetime.datetime.strptime(min_date, "%Y%m%d")

            for tag, s_ini, s_fim in _periodos(modo, start_dt, j_fim):
                print(f"  -> Chunk {s_ini} a {s_fim}...", end=" ", flush=True)
                dg, df_c = process_chunk(PARCEIRO, s_ini, s_fim)   # erro de carga interrompe
                if dg.is_empty():
                    print("VAZIO")
                    continue
                dg.write_parquet(os.path.join(temp_folder, f"dg_{tag}.parquet"))
                if not df_c.is_empty():
                    df_c.write_parquet(os.path.join(temp_folder, f"cancels_{tag}.parquet"))
                print(f"OK ({dg.height} linhas)")

        # 4. Consolidação em streaming
        dg_files = os.path.join(temp_folder, "dg_*.parquet")
        if any(f.startswith("dg_") for f in os.listdir(temp_folder)):
            final_csv_path = os.path.join(OUTPUT_DIR_DATA, f"CLTV_Base_{PARCEIRO}.csv")
            # de-para de produto aplicado aqui, por parceiro
            (pl.scan_parquet(dg_files)
               .join(df_prod.lazy(), on="ProdutoAtuarialDescricao", how="left")
               .sink_csv(final_csv_path))
            print(f"[SUCCESS] ARQUIVO PRINCIPAL SALVO EM: {final_csv_path}")
        if any(f.startswith("cancels_") for f in os.listdir(temp_folder)):
            cancel_csv_path = os.path.join(OUTPUT_DIR_CANCELS, f"HISTORICO_CANCELS_{PARCEIRO}.csv")
            pl.scan_parquet(os.path.join(temp_folder, "cancels_*.parquet")).sink_csv(cancel_csv_path)
            print(f"[SUCCESS] HISTÓRICO DE CANCELAMENTOS SALVO EM: {cancel_csv_path}")
    except Exception:
        print(f"\n[FALHA CRÍTICA] {PARCEIRO}\n{traceback.format_exc()}")
    finally:
        shutil.rmtree(temp_folder, ignore_errors=True)
        try:
            limpar_staging()   # libera o banco de apoio para o próximo parceiro
        except Exception as e:
            print(f"[WARNING] Não consegui apagar o staging: {e}")


if __name__ == "__main__":
    start_script = datetime.datetime.now()
    print(f"INICIANDO EXECUÇÃO TOTAL - {start_script:%d/%m/%Y %H:%M:%S}")

    os.makedirs(OUTPUT_DIR_DATA, exist_ok=True)
    os.makedirs(OUTPUT_DIR_CANCELS, exist_ok=True)
    parceiros_lista = CFG["parceiros"]
    df_prod = carregar_depara_produto()
    for p in parceiros_lista:
        run_smart_batch(p, df_prod)

    print(f"\n{'=' * 60}\n[MASTER] Consolidando todos os parceiros...\n{'=' * 60}")
    try:
        files = [os.path.join(OUTPUT_DIR_DATA, f) for f in os.listdir(OUTPUT_DIR_DATA)
                 if f.startswith("CLTV_Base_") and f.endswith(".csv")]
        if files:
            master = os.path.join(OUTPUT_DIR_DATA, "TOTAL_CLTV_GERAL.csv")
            # os arquivos por parceiro já trazem o de-para de produto: aqui só empilha
            pl.scan_csv(files).sink_csv(master)
            print(f"[SUCCESS] ARQUIVO MESTRE CLTV SALVO EM: {master}")
        files = [os.path.join(OUTPUT_DIR_CANCELS, f) for f in os.listdir(OUTPUT_DIR_CANCELS)
                 if f.startswith("HISTORICO_CANCELS_") and f.endswith(".csv")
                 and f != "TOTAL_HISTORICO_CANCELS.csv"]
        if files:
            master = os.path.join(OUTPUT_DIR_CANCELS, "TOTAL_HISTORICO_CANCELS.csv")
            pl.scan_csv(files).sink_csv(master)
            print(f"[SUCCESS] ARQUIVO MESTRE DE CANCELAMENTOS SALVO EM: {master}")
    except Exception:
        print(f"[ERROR] Falha na consolidação master:\n{traceback.format_exc()}")

    end_script = datetime.datetime.now()
    print(f"\nPROCESSO FINALIZADO EM: {end_script:%d/%m/%Y %H:%M:%S} | Duração: {end_script - start_script}")
