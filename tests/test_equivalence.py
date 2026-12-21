# Teste de equivalência: dg/df_cancels do código original vs v2, com dados sintéticos.
import sys, random, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import polars as pl
from reference_original import transform_old
from cltv.transform import transform_chunk, DG_KEYS

CURR_M = 202512


def add_months(yyyymm, k):
    i = (yyyymm // 100) * 12 + (yyyymm % 100) - 1 + k
    return (i // 12) * 100 + (i % 12) + 1


def gen(seed, n_contracts=1500, span=275):
    rnd = random.Random(seed)
    prods = ["PREST_MENSAL_A", "PREST_MENSAL_B", "GARANTIA_UNICO", "AUTO_UNICO"]
    dim, K, sin = [], [], []
    sid = 1000
    cpfs = [f"{i:011d}" for i in range(int(n_contracts * 0.7))]
    pending_refin = []
    for c in range(n_contracts):
        cv = f"CV{c:06d}"
        prod = rnd.choice(prods)
        monthly = "MENSAL" in prod
        cpf = rnd.choice(cpfs)
        sign_m = add_months(add_months(202512, -span), rnd.randint(0, span))
        sign = sign_m * 100 + rnd.randint(1, 28)
        # refin: nova venda assinada na data de cancelamento de uma anterior
        if pending_refin and rnd.random() < 0.3:
            cpf, prod, sign = pending_refin.pop()
            monthly = "MENSAL" in prod
            sign_m = sign // 100
        dur = rnd.randint(12, 120)
        vig_fim = 20991231 if rnd.random() < 0.1 else add_months(sign_m, dur) * 100 + 28
        cancel = None
        if rnd.random() < 0.5:
            cm = add_months(sign_m, rnd.randint(0, dur + 6))
            cancel = cm * 100 + rnd.randint(1, 28)
            if rnd.random() < 0.15:
                pending_refin.append((cpf, prod, cancel))
        premio = rnd.choice([29.9, 39.9, 49.9, 59.9]) if monthly else round(rnd.uniform(200, 3000), 2)
        sexo, ec, uf = rnd.choice("MF"), rnd.choice(["S", "C", "V"]), rnd.choice(["SP", "RJ", "MG"])
        n_end = 2 if rnd.random() < 0.1 else 1
        for e in range(n_end):
            # endosso > 0 sempre com fato no mês da assinatura (evita o caso conhecido de
            # competência duplicada no mês, que deixa o ORIGINAL não determinístico)
            has_sid = n_end > 1 or rnd.random() > 0.05
            sid += 1
            dim.append(dict(
                CertificadoSID=sid if has_sid else None, CertificadoEndossoName=str(e),
                CertificadoName=cv, ContratoVenda=cv, CertificadoDataAssinatura=sign,
                CertificadoPremio=premio, CertificadoVigenciaInicio=sign, CertificadoVigenciaFim=vig_fim,
                ClienteCpfCnpj=cpf, ClienteSexo=sexo, ClienteEstadoCivil=ec, ClienteGeografiaUF=uf,
                ParceiroDescricaoPadronizada="PARCEIRO_X", CertificadoDataCancelamento=cancel,
                ProdutoAtuarialDescricao=prod))
            if e > 0:
                K.append(dict(CertificadoSID=sid, DataCompetencia=sign_m * 100 + 15,
                              ValorPremioRetido=5.0, ValorComissao=1.0))
                continue
            if not has_sid:
                continue
            k0 = len(K)
            end_m = min(cancel // 100 if cancel else 999999, vig_fim // 100, CURR_M)
            m = sign_m
            if monthly:
                while m <= end_m:
                    if rnd.random() < 0.85:
                        v = premio
                        K.append(dict(CertificadoSID=sid, DataCompetencia=m * 100 + 15,
                                      ValorPremioRetido=v, ValorComissao=round(v * 0.2, 2)))
                    m = add_months(m, 1)
            else:
                K.append(dict(CertificadoSID=sid, DataCompetencia=sign_m * 100 + 15,
                              ValorPremioRetido=premio, ValorComissao=round(premio * 0.3, 2)))
            if cancel and rnd.random() < 0.5:   # restituição depois do cancelamento
                rm = add_months(cancel // 100, rnd.randint(0, 3))
                # sem colidir com mês que já tem prêmio: o ORIGINAL soma CertificadoPremio
                # uma vez por linha de emissão (diferença conhecida, ver relatório)
                used = {r["DataCompetencia"] // 100 for r in K[k0:]}
                if rm <= CURR_M and rm not in used:
                    K.append(dict(CertificadoSID=sid, DataCompetencia=rm * 100 + 15,
                                  ValorPremioRetido=-round(premio * 0.5, 2), ValorComissao=-1.0))
        if rnd.random() < 0.08:
            sm = add_months(sign_m, rnd.randint(0, 40))
            if sm <= CURR_M:
                sin.append(dict(ContratoVenda=cv, CertificadoName=cv, ProdutoAtuarialDescricao=prod,
                                DataInsercaoSinistro=sm * 100 + 10,
                                SinistroEventoValor=rnd.choice([-1.0, 1.0]) * round(rnd.uniform(100, 5000), 2)))
    dim = pl.DataFrame(dim, infer_schema_length=None)
    K = pl.DataFrame(K, schema={"CertificadoSID": pl.Int64, "DataCompetencia": pl.Int64,
                                "ValorPremioRetido": pl.Float64, "ValorComissao": pl.Float64})
    sin = pl.DataFrame(sin, schema={"ContratoVenda": pl.Utf8, "CertificadoName": pl.Utf8,
                                    "ProdutoAtuarialDescricao": pl.Utf8, "DataInsercaoSinistro": pl.Int64,
                                    "SinistroEventoValor": pl.Float64})
    # formato antigo: TEMP_CLTV = DIM ⋈ DetalheEmissoes (linha a linha)
    old_df = dim.join(K, on="CertificadoSID", how="left").drop("CertificadoSID")
    # formato novo: DIM ⋈ FATO mensal (como o staging_v2.sql gera)
    fato = (K.with_columns((pl.col("DataCompetencia") // 100).alias("AnoMes"))
            .group_by(["CertificadoSID", "AnoMes"]).agg([
                pl.col("ValorPremioRetido").sum(),
                pl.col("ValorPremioRetido").filter(pl.col("ValorPremioRetido") > 0).sum().alias("ValorPremioGanho"),
                pl.col("ValorPremioRetido").filter(pl.col("ValorPremioRetido") < 0).sum().alias("ValorRestituicao"),
                pl.col("ValorComissao").sum()]))
    new_df = (dim.join(fato, on="CertificadoSID", how="left")
              .with_columns((pl.col("AnoMes") * 100 + 1).alias("DataCompetencia")).drop(["AnoMes", "CertificadoSID"]))
    return old_df, new_df, sin


def norm(df, keys):
    return df.select(sorted(df.columns)).sort(keys, nulls_last=True)


def compare(name, a, b, keys):
    a, b = norm(a, keys), norm(b, keys)
    if a.columns != b.columns:
        return f"{name}: colunas diferentes {set(a.columns) ^ set(b.columns)}"
    if a.height != b.height:
        return f"{name}: linhas {a.height} vs {b.height}"
    for c in a.columns:
        x, y = a[c], b[c]
        if x.dtype.is_float():
            if not ((x - y).abs().fill_null(0) < 1e-6).all() or x.null_count() != y.null_count():
                return f"{name}: coluna {c} difere"
        elif not x.cast(pl.Utf8).equals(y.cast(pl.Utf8)):
            return f"{name}: coluna {c} difere"
    return None


if __name__ == "__main__":
    fails = 0
    for seed in range(int(sys.argv[1]) if len(sys.argv) > 1 else 5):
        for dedup in [False, True]:
            old_df, new_df, sin = gen(seed)
            dg_o, c_o = transform_old(old_df, sin, CURR_M, dedup_por_produto=dedup)
            dg_n, c_n = transform_chunk(new_df, sin, CURR_M, dedup_por_produto=dedup)
            errs = [e for e in [compare("dg", dg_o, dg_n, DG_KEYS),
                                compare("df_cancels", c_o, c_n, ["CertificadoName", "ProdutoAtuarialDescricao"])] if e]
            status = "OK " if not errs else "ERRO"
            fails += bool(errs)
            print(f"seed={seed} dedup_por_produto={dedup!s:5s} {status} dg={dg_o.height} linhas "
                  f"{' ; '.join(errs)}")
    sys.exit(1 if fails else 0)
