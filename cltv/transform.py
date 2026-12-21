# =============================================================================
# Transformação de um chunk da base CLTV
#
# Entrada: df no formato da TEMP_CLTV, mas mensal e vindo de DIM ⋈ FATO
#          (colunas extras ValorPremioGanho / ValorRestituicao já somadas no SQL).
# Saída:   (dg, df_cancels), iguais às do código original.
#
# O que muda em relação ao original:
#   - Etapa 6: sem cross join. Cada certificado gera linhas só da assinatura
#     até o "evento" = max(cancelamento, último mês com prêmio, último sinistro).
#     Do evento até hoje, as linhas são criadas já agregadas (cauda), porque
#     nesses meses tudo é constante: valores 0, PAID=0, mesmo CANCEL/TIPO_CANCEL.
#   - Etapa 7: o join com df_agg traz só as colunas usadas (sem colunas _right).
#   - PRICING determinístico: prêmio da primeira linha do certificado
#     (o original usa unique() sem keep, que pega uma linha qualquer).
# As demais regras (etapas 2 a 5 e 8 a 11) estão iguais ao original.
# =============================================================================
import polars as pl
import datetime

N, P = "CertificadoName", "ProdutoAtuarialDescricao"

DG_KEYS = [
    "SIGN_MONTH", "DT_RFRN", "ProdutoAtuarialDescricao", "MOB", "PAID",
    "CANCEL", "TIPO_CANCEL", "ClienteSexo", "ClienteEstadoCivil",
    "CANCEL_MONTH", "ParceiroDescricaoPadronizada", "PRICING", "VIGENTE", "NEW_PRODUCT",
]
DG_VALUES = [
    "ValorPremioRetido", "ValorPremioGanho", "ValorRestituicao", "CertificadoCount",
    "ValorComissao", "SinistroEventoValor", "CertificadoPremio", "CLAIM",
]


def _idx(expr):
    """AAAAMM -> índice de mês contínuo (ano*12 + mês-1)."""
    return (expr // 100) * 12 + (expr % 100) - 1


def _yyyymm(expr):
    """índice de mês -> AAAAMM."""
    return ((expr // 12) * 100 + (expr % 12) + 1).cast(pl.Int32)


def safe_date_convert(col_name):
    return (
        pl.col(col_name).cast(pl.Utf8)
        .str.replace_all(r"-", "")
        .str.slice(0, 8)
        .str.to_date("%Y%m%d", strict=False)
    )


def transform_chunk(df, df_sin, curr_m=None, dedup_por_produto=False):
    """dedup_por_produto=True: deduplica cliente por (ContratoVenda, Produto)
    em vez de (ContratoVenda, DataAssinatura). Configurável por parceiro."""
    if curr_m is None:
        curr_m = int(datetime.datetime.now().strftime("%Y%m"))
    curr_idx = (curr_m // 100) * 12 + (curr_m % 100) - 1

    # 2. Datas (igual ao original)
    df = df.with_columns([
        safe_date_convert("CertificadoDataAssinatura").alias("CertificadoDataAssinatura"),
        safe_date_convert("DataCompetencia").alias("DataCompetencia"),
        safe_date_convert("CertificadoVigenciaFim").alias("CertificadoVigenciaFim"),
        safe_date_convert("CertificadoDataCancelamento").alias("CertificadoDataCancelamento"),
        pl.col("CertificadoEndossoName").cast(pl.Int64),
    ])

    # 3. Regras de negócio (igual; ganho/restituição já vêm somados do SQL)
    df = df.with_columns([
        pl.col("ValorPremioRetido").fill_null(0),
        pl.col("ValorPremioGanho").fill_null(0),
        pl.col("ValorRestituicao").fill_null(0),
        pl.col("ValorComissao").fill_null(0),
        pl.col("DataCompetencia").fill_null(pl.col("CertificadoDataAssinatura").dt.month_end()),
        pl.when(pl.col("CertificadoEndossoName") != 0).then(0)
          .otherwise(pl.col("CertificadoPremio")).alias("CertificadoPremio"),
    ])
    df_last_prod = (
        df.sort(["CertificadoDataAssinatura", "CertificadoVigenciaInicio", "CertificadoVigenciaFim"])
        .unique(subset="ContratoVenda", keep="last")
        .select([
            pl.col("ContratoVenda"),
            pl.col(P).alias("ProdutoAtuarial_last"),
            pl.col("CertificadoDataAssinatura").alias("DataAssinatura_last"),
        ])
    )
    df = df.join(df_last_prod, on="ContratoVenda", how="left")

    # 4. Deduplicação de clientes (igual)
    if dedup_por_produto:
        df_client_info = (
            df.sort([N, "CertificadoVigenciaFim"])
            .group_by(["ContratoVenda", P])
            .agg([pl.col(c).first() for c in
                  ["ClienteSexo", "ClienteEstadoCivil", "ClienteGeografiaUF", "ClienteCpfCnpj"]])
        )
        df = df.drop(["ClienteSexo", "ClienteEstadoCivil", "ClienteGeografiaUF", "ClienteCpfCnpj"]) \
               .join(df_client_info, on=["ContratoVenda", P], how="left")
    else:
        df_client_info = (
            df.sort([N, "CertificadoVigenciaFim"])
            .group_by(["ContratoVenda", "CertificadoDataAssinatura"])
            .agg([
                pl.col(P).first(),
                pl.col("ClienteSexo").first(),
                pl.col("ClienteEstadoCivil").first(),
                pl.col("ClienteGeografiaUF").first(),
                pl.col("ClienteCpfCnpj").first(),
                pl.col("CertificadoVigenciaFim").last(),
                pl.col("CertificadoVigenciaInicio").first(),
            ])
        )
        df = df.drop([P, "ClienteSexo", "ClienteEstadoCivil", "ClienteGeografiaUF",
                      "ClienteCpfCnpj", "CertificadoVigenciaInicio", "CertificadoVigenciaFim"]) \
               .join(df_client_info, on=["ContratoVenda", "CertificadoDataAssinatura"], how="left")

    # 5. Agregação df_agg (igual, exceto ganho/restituição somados)
    df_agg = (
        df.group_by([
            "ContratoVenda", "CertificadoDataAssinatura", "ClienteCpfCnpj",
            "ClienteSexo", "ClienteEstadoCivil", "ClienteGeografiaUF",
            "ParceiroDescricaoPadronizada", P, "DataCompetencia",
            "ProdutoAtuarial_last", "DataAssinatura_last",
        ])
        .agg([
            pl.col("ValorPremioRetido").sum(),
            pl.col("ValorPremioGanho").sum(),
            pl.col("ValorRestituicao").sum(),
            pl.col("ValorComissao").sum(),
            pl.col("CertificadoDataCancelamento").max(),
            pl.col("CertificadoVigenciaFim").max(),
            pl.col("CertificadoPremio").sum(),
        ])
        .rename({"ContratoVenda": N})
        .with_columns([
            pl.col("DataCompetencia").dt.strftime("%Y%m").cast(pl.Int32).alias("DT_RFRN"),
            pl.col("CertificadoDataAssinatura").dt.strftime("%Y%m").cast(pl.Int32).alias("SIGN_MONTH"),
            pl.when(
                (pl.col(P) != pl.col("ProdutoAtuarial_last")) &
                (pl.col("CertificadoDataAssinatura") < pl.col("DataAssinatura_last") - datetime.timedelta(days=5)))
            .then(1).otherwise(0).alias("NEW_PRODUCT"),
        ])
    )
    del df

    # 8a. Sinistros agregados (antecipado: o último mês com sinistro define o evento)
    df_sin_agg = (
        df_sin.drop(N).with_columns([
            pl.col("ContratoVenda").cast(pl.Utf8).alias(N),
            safe_date_convert("DataInsercaoSinistro").alias("DataInsercaoSinistro"),
        ])
        .with_columns(pl.col("DataInsercaoSinistro").dt.strftime("%Y%m").cast(pl.Int32).alias("DT_RFRN"))
        .group_by([N, P, "DT_RFRN"]).agg(pl.col("SinistroEventoValor").sum())
    )

    # 6. Base de vendas + mês do evento de cada certificado
    df_sales_base = df_agg.select([
        N, "SIGN_MONTH", "CertificadoDataAssinatura", "CertificadoDataCancelamento",
        "CertificadoVigenciaFim", P, "ClienteSexo", "ClienteEstadoCivil",
        "ParceiroDescricaoPadronizada", "NEW_PRODUCT",
    ]).unique(subset=[N, P])

    last_fact = df_agg.group_by([N, P]).agg(pl.col("DT_RFRN").max().alias("_last_fact"))
    last_claim = (df_sin_agg.with_columns(pl.col(N).cast(pl.Utf8))
                  .group_by([N, P]).agg(pl.col("DT_RFRN").max().alias("_last_claim")))
    df_sales_base = (
        df_sales_base
        .with_columns(pl.col(N).cast(pl.Utf8))
        .join(last_fact.with_columns(pl.col(N).cast(pl.Utf8)), on=[N, P], how="left")
        .join(last_claim, on=[N, P], how="left")
        .with_columns([
            _idx(pl.col("SIGN_MONTH")).alias("_sign_idx"),
            pl.col("CertificadoDataCancelamento").dt.strftime("%Y%m").cast(pl.Int32).alias("_cancel_m"),
            pl.col("CertificadoVigenciaFim").dt.strftime("%Y%m").cast(pl.Int32).alias("_vig_m"),
        ])
        .with_columns(
            pl.min_horizontal(
                _idx(pl.max_horizontal("SIGN_MONTH", "_cancel_m", "_last_fact", "_last_claim")),
                pl.lit(curr_idx),
            ).alias("_event_idx")
        )
    )

    # 6b. Expansão por certificado só até o evento (substitui o cross join)
    df_expanded = (
        df_sales_base
        .filter(pl.col("_sign_idx").is_not_null() & (pl.col("_sign_idx") <= pl.col("_event_idx")))
        .with_columns(pl.int_ranges(pl.col("_sign_idx"), pl.col("_event_idx") + 1).alias("_m"))
        .explode("_m")
        .with_columns(_yyyymm(pl.col("_m")).alias("DT_RFRN"))
        .drop(["_m", "_last_fact", "_last_claim"])
    )

    # 7. O JOIN DECISIVO: só as colunas que são usadas depois
    agg_slim = df_agg.select([
        pl.col(N).cast(pl.Utf8), P, "DT_RFRN", "ClienteCpfCnpj",
        "ValorPremioRetido", "ValorPremioGanho", "ValorRestituicao", "ValorComissao", "CertificadoPremio",
    ])
    df_final = df_expanded.join(agg_slim, on=[N, P, "DT_RFRN"], how="left").with_columns([
        pl.col("ValorPremioRetido").fill_null(0),
        pl.col("ValorPremioGanho").fill_null(0),
        pl.col("ValorRestituicao").fill_null(0),
        pl.col("ValorComissao").fill_null(0),
        pl.col("CertificadoPremio").fill_null(0),
        (_idx(pl.col("DT_RFRN")) - pl.col("_sign_idx")).cast(pl.Int32).alias("MOB"),
    ])

    # 8b. Sinistros
    df_final = df_final.join(df_sin_agg, on=[N, P, "DT_RFRN"], how="left") \
                       .with_columns(pl.col("SinistroEventoValor").fill_null(0))

    # 9. Flags (igual)
    df_final = df_final.with_columns([
        pl.when(pl.col("ValorPremioRetido") > 0).then(1).otherwise(0).alias("PAID"),
        pl.when(pl.col("CertificadoDataCancelamento").is_not_null() &
                (pl.col("_cancel_m") <= pl.col("DT_RFRN"))).then(1).otherwise(0).alias("CANCEL"),
        pl.when(pl.col("_cancel_m") == pl.col("DT_RFRN")).then(1).otherwise(0).alias("CANCEL_MONTH"),
        pl.when(pl.col("_vig_m") > pl.col("DT_RFRN")).then(1).otherwise(0).alias("VIGENTE"),
    ])

    # 10. QTD_N_PAGO (igual)
    df_final = df_final.sort([N, "DT_RFRN"])
    df_final = df_final.with_columns(
        pl.when(pl.col("PAID") == 0)
        .then(pl.col("PAID").cum_count().over([N, "PAID"]) + 0)
        .otherwise(0)
        .alias("QTD_N_PAGO")
    )

    # 11. Classificação (igual; PRICING determinístico)
    pms_products = (df_final.filter((pl.col("MOB") >= 1) & (pl.col("PAID") == 1))
                    .select(P).unique().to_series().to_list())
    df_cancel_map = (
        df_final.filter(pl.col(P).is_in(pms_products) & (pl.col("CANCEL_MONTH") == 1))
        .with_columns(
            pl.when((pl.col("DT_RFRN") == pl.col("SIGN_MONTH")) & (pl.col("PAID") == 0)).then(pl.lit("NOT A SALE"))
            .when(pl.col("QTD_N_PAGO") >= 2).then(pl.lit("INVOL"))
            .otherwise(pl.lit("VOL")).alias("TIPO_CANCEL_MAP")
        ).select([N, "TIPO_CANCEL_MAP"]).unique(subset=[N])
    )
    pms_price_products = (
        df_final.filter(pl.col(P).is_in(pms_products) & (pl.col("PAID") == 1) &
                        (pl.col("SIGN_MONTH") == pl.col("DT_RFRN")))
        .group_by(P).agg(pl.col("CertificadoPremio").n_unique().alias("n_u"))
        .filter(pl.col("n_u") <= 5).select(P).to_series().to_list()
    )
    df_pricing_map = (
        df_final.filter(pl.col(P).is_in(pms_price_products))
        .select([N, "CertificadoPremio"]).unique(subset=[N], keep="first", maintain_order=True)
        .rename({"CertificadoPremio": "PRICING_MAP"})
    )
    df_refin_ids = (
        df_final.select([N, "ClienteCpfCnpj", P, "CertificadoDataAssinatura"]).unique()
        .join(df_final.select([N, "ClienteCpfCnpj", P, "CertificadoDataCancelamento"]).unique(),
              on=["ClienteCpfCnpj", P], how="inner")
        .filter((pl.col("CertificadoDataCancelamento") == pl.col("CertificadoDataAssinatura")) &
                (pl.col(N) != pl.col(N + "_right")))
        .select(N).unique()
    )[N].to_list()

    def tipo_cancel_expr():
        return (
            pl.when(pl.col("CANCEL") == 0)
            .then(pl.when((pl.col("PAID") == 0) & pl.col(P).is_in(pms_products)).then(pl.lit("SUSPENSO"))
                  .otherwise(pl.lit("ATIVO")))
            .otherwise(
                pl.when(pl.col(N).is_in(df_refin_ids)).then(pl.lit("REFIN")).otherwise(
                    pl.when(pl.col("TIPO_CANCEL_MAP").is_not_null()).then(pl.col("TIPO_CANCEL_MAP"))
                    .otherwise(pl.lit("OTHERS"))))
            .alias("TIPO_CANCEL")
        )

    df_final = (df_final.join(df_cancel_map, on=N, how="left").join(df_pricing_map, on=N, how="left")
                .with_columns(tipo_cancel_expr())
                .with_columns(pl.col("PRICING_MAP").fill_null(-1).alias("PRICING"))
                .drop(["TIPO_CANCEL_MAP", "PRICING_MAP"]))

    # 12a. Agregação dos meses por certificado
    def agg_exprs():
        return [
            pl.col("ValorPremioRetido").sum(), pl.col("ValorPremioGanho").sum(),
            pl.col("ValorRestituicao").sum(), pl.col(N).count().alias("CertificadoCount"),
            pl.col("ValorComissao").sum(), pl.col("SinistroEventoValor").sum(),
            pl.col("CertificadoPremio").sum(),
            pl.col("SinistroEventoValor").lt(0).sum().alias("CLAIM"),
        ]
    dg_seg = df_final.group_by(DG_KEYS).agg(agg_exprs())

    # 12b. Cauda: do mês seguinte ao evento até hoje, já agregada
    tail_certs = (
        df_sales_base.filter(pl.col("_event_idx") < curr_idx)
        .join(df_cancel_map, on=N, how="left").join(df_pricing_map, on=N, how="left")
        .with_columns([
            pl.lit(0).alias("PAID"),
            pl.when(pl.col("CertificadoDataCancelamento").is_not_null()).then(1).otherwise(0).alias("CANCEL"),
            pl.col("PRICING_MAP").fill_null(-1).alias("PRICING"),
        ])
        .with_columns(tipo_cancel_expr())
    )
    # Cada certificado entra na cauda em (evento + 1) e muda de VIGENTE=1 para 0
    # no mês de fim da vigência. Em vez de gerar uma linha por certificado e mês,
    # somamos as entradas e saídas por grupo e acumulamos (cum_sum): o número de
    # linhas fica do tamanho do próprio dg, e não do número de certificados.
    static = ["SIGN_MONTH", "_sign_idx", P, "ClienteSexo", "ClienteEstadoCivil",
              "ParceiroDescricaoPadronizada", "PRICING", "NEW_PRODUCT", "CANCEL", "TIPO_CANCEL"]
    tc = tail_certs.with_columns([
        (pl.col("_event_idx") + 1).alias("_start"),
        _idx(pl.col("_vig_m")).alias("_tv"),          # 1º mês com VIGENTE = 0
    ])
    v1 = pl.col("_tv").is_not_null() & (pl.col("_start") < pl.col("_tv"))
    deltas = pl.concat([
        tc.filter(v1).select(static + [pl.lit(1).alias("VIGENTE"), pl.col("_start").alias("_m"), pl.lit(1).alias("_d")]),
        tc.filter(v1 & (pl.col("_tv") <= curr_idx)).select(static + [pl.lit(1).alias("VIGENTE"), pl.col("_tv").alias("_m"), pl.lit(-1).alias("_d")]),
        tc.with_columns(pl.max_horizontal("_start", "_tv").alias("_m0"))
          .filter(pl.col("_m0") <= curr_idx)
          .select(static + [pl.lit(0).alias("VIGENTE"), pl.col("_m0").alias("_m"), pl.lit(1).alias("_d")]),
    ]).group_by(static + ["VIGENTE", "_m"]).agg(pl.col("_d").sum())
    gkeys = static + ["VIGENTE"]
    dg_tail = (
        deltas.group_by(gkeys).agg(pl.col("_m").min().alias("_m_ini"))
        .with_columns(pl.int_ranges(pl.col("_m_ini"), curr_idx + 1).alias("_m"))
        .explode("_m").drop("_m_ini")
        .join(deltas, on=gkeys + ["_m"], how="left", nulls_equal=True)
        .with_columns(pl.col("_d").fill_null(0))
        .sort(gkeys + ["_m"], nulls_last=True)
        .with_columns(pl.col("_d").cum_sum().over(gkeys).alias("CertificadoCount"))
        .filter(pl.col("CertificadoCount") > 0)
        .with_columns([
            _yyyymm(pl.col("_m")).alias("DT_RFRN"),
            (pl.col("_m") - pl.col("_sign_idx")).cast(pl.Int32).alias("MOB"),
            pl.lit(0).alias("PAID"),
            pl.lit(0).alias("CANCEL_MONTH"),
            pl.lit(0.0).alias("ValorPremioRetido"), pl.lit(0.0).alias("ValorPremioGanho"),
            pl.lit(0.0).alias("ValorRestituicao"), pl.lit(0.0).alias("ValorComissao"),
            pl.lit(0.0).alias("SinistroEventoValor"), pl.lit(0.0).alias("CertificadoPremio"),
            pl.lit(0).alias("CLAIM"),
        ])
    )
    dg_tail = dg_tail.select([pl.col(c).cast(dg_seg.schema[c]) for c in DG_KEYS + DG_VALUES])

    dg = (pl.concat([dg_seg.select(DG_KEYS + DG_VALUES), dg_tail])
          .group_by(DG_KEYS).agg([pl.col(c).sum() for c in DG_VALUES]))

    # df_cancels: valores não mudam (cauda é zero); TIPO_CANCEL final vem da cauda quando existe
    df_cancels = (
        df_final.group_by([N, P]).agg([
            pl.col("ValorPremioRetido").sum(), pl.col("ValorPremioGanho").sum(),
            pl.col("ValorRestituicao").sum(), pl.col("ValorComissao").sum(),
            pl.col("SinistroEventoValor").sum(),
            pl.col("TIPO_CANCEL").sort_by("DT_RFRN").last(),
            pl.col("CertificadoDataCancelamento").last(),
        ])
        .join(tail_certs.select([N, P, pl.col("TIPO_CANCEL").alias("_tc_tail")]), on=[N, P], how="left")
        .with_columns(pl.coalesce("_tc_tail", "TIPO_CANCEL").alias("TIPO_CANCEL"))
        .drop("_tc_tail")
    )
    return dg, df_cancels
