# Referência: process_chunk da versão anterior, só com a carga trocada por parâmetros.
# Patches de teste: (1) mês atual fixo (CURR_M); (2) PRICING com keep="first" (o original pega uma linha qualquer).
import polars as pl, datetime
from dateutil.relativedelta import relativedelta

def transform_old(df, df_sin, CURR_M, dedup_por_produto=False):
    # 2. Conversão de Datas Robusta
    def safe_date_convert(col_name):
        return (
            pl.col(col_name).cast(pl.Utf8)
            .str.replace_all(r"-", "")
            .str.slice(0, 8)
            .str.to_date("%Y%m%d", strict=False)
        )

    df = df.with_columns([
        safe_date_convert("CertificadoDataAssinatura").alias("CertificadoDataAssinatura"),
        safe_date_convert("DataCompetencia").alias("DataCompetencia"),
        safe_date_convert("CertificadoVigenciaFim").alias("CertificadoVigenciaFim"),
        safe_date_convert("CertificadoDataCancelamento").alias("CertificadoDataCancelamento"),
        pl.col("CertificadoEndossoName").cast(pl.Int64)
    ])

    # 3. Regras de Negócio
    df = df.with_columns([
        pl.col("ValorPremioRetido").fill_null(0),
        pl.col("ValorComissao").fill_null(0),
        pl.col("DataCompetencia").fill_null(pl.col("CertificadoDataAssinatura").dt.month_end()),
        pl.when(pl.col("CertificadoEndossoName") != 0).then(0).otherwise(pl.col("CertificadoPremio")).alias("CertificadoPremio")
    ])
    df_last_prod = (
        df.sort(["CertificadoDataAssinatura", "CertificadoVigenciaInicio", "CertificadoVigenciaFim"])
        .unique(subset="ContratoVenda", keep="last")
        .select([
            pl.col("ContratoVenda"),
            pl.col("ProdutoAtuarialDescricao").alias("ProdutoAtuarial_last"),
            pl.col("CertificadoDataAssinatura").alias("DataAssinatura_last")
        ])
    )

    # Adiciona a coluna de referência ao df principal logo no início
    df = df.join(df_last_prod, on="ContratoVenda", how="left")
    # 4. Deduplicação de Clientes
    if dedup_por_produto:
        df_client_info = (
            df.sort(["CertificadoName", "CertificadoVigenciaFim"])
            .group_by(["ContratoVenda", "ProdutoAtuarialDescricao"])
            .agg([
                pl.col("ClienteSexo").first(),
                pl.col("ClienteEstadoCivil").first(),
                pl.col("ClienteGeografiaUF").first(),
                pl.col("ClienteCpfCnpj").first(),
            ])
        )
        # Remove colunas antigas e junta as informações limpas
        df = df.drop(["ClienteSexo", "ClienteEstadoCivil", "ClienteGeografiaUF", "ClienteCpfCnpj"]) \
            .join(df_client_info, on=["ContratoVenda", "ProdutoAtuarialDescricao"], how="left")
    else:
        df_client_info = (
            df.sort(["CertificadoName", "CertificadoVigenciaFim"])
            .group_by(["ContratoVenda", "CertificadoDataAssinatura"])
            .agg([
                pl.col("ProdutoAtuarialDescricao").first(),
                pl.col("ClienteSexo").first(),
                pl.col("ClienteEstadoCivil").first(),
                pl.col("ClienteGeografiaUF").first(),
                pl.col("ClienteCpfCnpj").first(),
                pl.col("CertificadoVigenciaFim").last(),
                pl.col("CertificadoVigenciaInicio").first()
            ])
        )
        # Remove colunas antigas e junta as informações limpas
        df = df.drop(["ProdutoAtuarialDescricao", "ClienteSexo", "ClienteEstadoCivil", "ClienteGeografiaUF",
                      "ClienteCpfCnpj", "CertificadoVigenciaInicio", "CertificadoVigenciaFim"]) \
            .join(df_client_info, on=["ContratoVenda", "CertificadoDataAssinatura"], how="left")

    # 5. Agregação df_agg
    df_agg = (
        df.group_by([
            "ContratoVenda", "CertificadoDataAssinatura", "ClienteCpfCnpj",
            "ClienteSexo", "ClienteEstadoCivil", "ClienteGeografiaUF",
            "ParceiroDescricaoPadronizada", "ProdutoAtuarialDescricao", "DataCompetencia", "ProdutoAtuarial_last", "DataAssinatura_last"
        ])
        .agg([
            pl.col("ValorPremioRetido").sum(),
            pl.col("ValorPremioRetido").filter(pl.col("ValorPremioRetido") > 0).sum().alias("ValorPremioGanho"),
            pl.col("ValorPremioRetido").filter(pl.col("ValorPremioRetido") < 0).sum().alias("ValorRestituicao"),
            pl.col("ValorComissao").sum(),
            pl.col("CertificadoDataCancelamento").max(),
            pl.col("CertificadoVigenciaFim").max(),
            pl.col("CertificadoPremio").sum(),
        ])
        .rename({"ContratoVenda": "CertificadoName"})
        .with_columns([
            pl.col("DataCompetencia").dt.strftime("%Y%m").cast(pl.Int32).alias("DT_RFRN"),
            pl.col("CertificadoDataAssinatura").dt.strftime("%Y%m").cast(pl.Int32).alias("SIGN_MONTH"),
            pl.when(
                (pl.col("ProdutoAtuarialDescricao") != pl.col("ProdutoAtuarial_last")) &
                (pl.col('CertificadoDataAssinatura') < pl.col('DataAssinatura_last') - datetime.timedelta(days=5)))
            .then(1)
            .otherwise(0)
            .alias("NEW_PRODUCT")
        ])
    )  # [?] fechamento não visível entre as fotos 79 e 80

    # 6. Expansão de Meses
    min_m = df_agg["SIGN_MONTH"].min()
    curr_m = str(CURR_M)
    months_list = []
    try:
        d = datetime.datetime.strptime(str(min_m), "%Y%m")
        while int(d.strftime("%Y%m")) <= int(curr_m):
            months_list.append(int(d.strftime("%Y%m")))
            d += relativedelta(months=1)
    except: pass

    df_calendar = pl.DataFrame({"DT_RFRN": months_list}).with_columns(pl.col("DT_RFRN").cast(pl.Int32))

    df_sales_base = df_agg.select(["CertificadoName", "SIGN_MONTH", "CertificadoDataAssinatura", "CertificadoDataCancelamento",
        "CertificadoVigenciaFim", "ProdutoAtuarialDescricao", "ClienteSexo", "ClienteEstadoCivil", "ParceiroDescricaoPadronizada", "NEW_PRODUCT"]).unique(subset=["CertificadoName", "ProdutoAtuarialDescricao"])

    df_expanded = df_sales_base.join(df_calendar, how="cross").filter(pl.col("DT_RFRN") >= pl.col("SIGN_MONTH"))

    # 7. O JOIN DECISIVO
    df_final = df_expanded.join(
        df_agg, on=["CertificadoName", "ProdutoAtuarialDescricao", "DT_RFRN"], how="left"
    ).with_columns([
        pl.col("CertificadoName").cast(pl.Utf8),
        pl.col("ValorPremioRetido").fill_null(0),
        pl.col("ValorPremioGanho").fill_null(0),
        pl.col("ValorRestituicao").fill_null(0),
        pl.col("ValorComissao").fill_null(0),
        pl.col("CertificadoPremio").fill_null(0),
        pl.col("DataCompetencia").fill_null(pl.col("DT_RFRN").cast(pl.Utf8).str.to_date("%Y%m", strict=False))
    ]).with_columns([
        ((pl.col("DT_RFRN").cast(pl.Utf8).str.to_date("%Y%m", strict=False).dt.year() * 12 +
          pl.col("DT_RFRN").cast(pl.Utf8).str.to_date("%Y%m", strict=False).dt.month()) -
         (pl.col("CertificadoDataAssinatura").dt.year() * 12 + pl.col("CertificadoDataAssinatura").dt.month())).alias("MOB")
    ])

    # 8. Sinistros
    df_sin_prep = df_sin.drop("CertificadoName").with_columns([
        pl.col("ContratoVenda").cast(pl.Utf8).alias("CertificadoName"),
        safe_date_convert("DataInsercaoSinistro").alias("DataInsercaoSinistro")
    ])
    df_sin_agg = (
        df_sin_prep.with_columns(pl.col("DataInsercaoSinistro").dt.strftime("%Y%m").cast(pl.Int32).alias("DT_RFRN"))
        .group_by(["CertificadoName", "ProdutoAtuarialDescricao", "DT_RFRN"]).agg(pl.col("SinistroEventoValor").sum())
    )
    df_final = df_final.join(df_sin_agg, on=["CertificadoName", "ProdutoAtuarialDescricao", "DT_RFRN"], how="left").with_columns(pl.col("SinistroEventoValor").fill_null(0))

    # 9. Flags
    df_final = df_final.with_columns([
        pl.when(pl.col("ValorPremioRetido") > 0).then(1).otherwise(0).alias("PAID"),
        pl.when(pl.col("CertificadoDataCancelamento").is_not_null() & (pl.col("CertificadoDataCancelamento").dt.strftime("%Y%m").cast(pl.Int32) <=
            pl.col("DT_RFRN"))).then(1).otherwise(0).alias("CANCEL"),
        pl.when(pl.col("CertificadoDataCancelamento").dt.strftime("%Y%m").cast(pl.Int32) == pl.col("DT_RFRN")).then(1).otherwise(0).alias("CANCEL_MONTH"),
        pl.when(pl.col("CertificadoVigenciaFim").dt.strftime("%Y%m").cast(pl.Int32) > pl.col("DT_RFRN")).then(1).otherwise(0).alias("VIGENTE")
    ])

    # 10. QTD_N_PAGO
    df_final = df_final.sort(["CertificadoName", "DT_RFRN"])
    df_final = df_final.with_columns(
        pl.when(pl.col("PAID") == 0)
        .then(pl.col("PAID").cum_count().over(["CertificadoName", "PAID"]) + 0)
        .otherwise(0)
        .alias("QTD_N_PAGO")
    )

    # 11. Classificação
    pms_products = df_final.filter((pl.col("MOB") >= 1) & (pl.col("PAID") == 1)).select("ProdutoAtuarialDescricao").unique().to_series().to_list()

    df_cancel_map = (
        df_final.filter((pl.col("ProdutoAtuarialDescricao").is_in(pms_products)) & (pl.col("CANCEL_MONTH") == 1))
        .with_columns(
            pl.when((pl.col("DT_RFRN") == pl.col("SIGN_MONTH")) & (pl.col("PAID") == 0)).then(pl.lit("NOT A SALE"))
            .when(pl.col("QTD_N_PAGO") >= 2).then(pl.lit("INVOL"))
            .otherwise(pl.lit("VOL")).alias("TIPO_CANCEL_MAP")
        ).select(["CertificadoName", "TIPO_CANCEL_MAP"]).unique(subset=["CertificadoName"])
    )

    pms_price_products = (
        df_final.filter((pl.col("ProdutoAtuarialDescricao").is_in(pms_products)) & (pl.col("PAID") == 1) & (pl.col("SIGN_MONTH") == pl.col("DT_RFRN")))
        .group_by("ProdutoAtuarialDescricao").agg(pl.col("CertificadoPremio").n_unique().alias("n_u"))
        .filter(pl.col("n_u") <= 5).select("ProdutoAtuarialDescricao").to_series().to_list()
    )

    df_pricing_map = (
        df_final.filter(pl.col("ProdutoAtuarialDescricao").is_in(pms_price_products))
        .select(["CertificadoName", "CertificadoPremio"]).unique(subset=["CertificadoName"], keep="first", maintain_order=True).rename({"CertificadoPremio": "PRICING_MAP"})
    )

    df_final = df_final.join(df_cancel_map, on="CertificadoName", how="left").join(df_pricing_map, on="CertificadoName", how="left")

    # Isso evita duplicar a contagem de vendas no histórico
    df_refin_check = df_final.select([
        "CertificadoName", "ClienteCpfCnpj", "ProdutoAtuarialDescricao", "CertificadoDataCancelamento"
    ]).unique(subset=["ClienteCpfCnpj", "ProdutoAtuarialDescricao", "CertificadoDataCancelamento"])

    # Simulando o seu merge de refinanciamento para identificar o que deve ser marcado como 'REFIN'
    # No Polars, fazemos um join de si mesmo para comparar a data de cancelamento com a nova assinatura
    df_refin_ids = (
        df_final.select(["CertificadoName", "ClienteCpfCnpj", "ProdutoAtuarialDescricao", "CertificadoDataAssinatura"])
        .unique()
        .join(df_final.select(["CertificadoName", "ClienteCpfCnpj", "ProdutoAtuarialDescricao", "CertificadoDataCancelamento"]).unique(),
              on=["ClienteCpfCnpj", "ProdutoAtuarialDescricao"], how="inner")
        .filter((pl.col("CertificadoDataCancelamento") == pl.col("CertificadoDataAssinatura")) &
                (pl.col("CertificadoName") != pl.col("CertificadoName_right")))
        .select("CertificadoName")
        .unique()
    )["CertificadoName"].to_list()

    df_final = df_final.with_columns(
        pl.when(pl.col("CANCEL") == 0)
            .then(
                pl.when((pl.col("PAID") == 0) & (pl.col("ProdutoAtuarialDescricao").is_in(pms_products))).then(pl.lit("SUSPENSO"))
                .otherwise(pl.lit("ATIVO"))
            ).otherwise(
        pl.when(pl.col("CertificadoName").is_in(df_refin_ids)).then(pl.lit("REFIN")).otherwise(
        pl.when(pl.col("TIPO_CANCEL_MAP").is_not_null()).then(pl.col("TIPO_CANCEL_MAP"))
            .otherwise(pl.lit("OTHERS"))
        )).alias("TIPO_CANCEL")
    ).with_columns(
        pl.col("PRICING_MAP").fill_null(-1).alias("PRICING")
    ).drop(["TIPO_CANCEL_MAP", "PRICING_MAP"])

    # 12. Agregação Final
    dg = df_final.group_by([
        "SIGN_MONTH", "DT_RFRN", "ProdutoAtuarialDescricao", "MOB", "PAID",
        "CANCEL", "TIPO_CANCEL", "ClienteSexo", "ClienteEstadoCivil",
        "CANCEL_MONTH", "ParceiroDescricaoPadronizada", "PRICING", "VIGENTE", "NEW_PRODUCT"
    ]).agg([
        pl.col("ValorPremioRetido").sum(),
        pl.col("ValorPremioGanho").sum(),
        pl.col("ValorRestituicao").sum(),
        pl.col("CertificadoName").count().alias("CertificadoCount"),
        pl.col("ValorComissao").sum(),
        pl.col("SinistroEventoValor").sum(),
        pl.col("CertificadoPremio").sum(),
        pl.col("SinistroEventoValor").lt(0).sum().alias("CLAIM")
    ])

    # Garantia de colunas
    required_columns = [
        "SIGN_MONTH", "DT_RFRN", "ProdutoAtuarialDescricao", "MOB", "PAID",
        "CANCEL", "TIPO_CANCEL", "ClienteSexo", "ClienteEstadoCivil",
        "CANCEL_MONTH", "ParceiroDescricaoPadronizada", "PRICING", "VIGENTE",
        "ValorPremioRetido", "ValorPremioGanho", "ValorRestituicao", "CertificadoCount", "ValorComissao",
        "SinistroEventoValor", "CertificadoPremio", "CLAIM", "NEW_PRODUCT"
    ]
    for col in required_columns:
        if col not in dg.columns:
            if col in ["ValorPremioRetido", "ValorComissao", "SinistroEventoValor", "CertificadoPremio", "CLAIM", "CertificadoCount"]:
                dg = dg.with_columns(pl.lit(0).alias(col))
            elif col == "PRICING":
                dg = dg.with_columns(pl.lit(-1).alias(col))
            elif col == "TIPO_CANCEL":
                dg = dg.with_columns(pl.lit("OTHERS").alias(col))
            else:
                dg = dg.with_columns(pl.lit(None).alias(col))

    # --- NOVO: Preparar df_cancels para salvamento externo ---
    df_cancels = (
        df_final.group_by(["CertificadoName", "ProdutoAtuarialDescricao"])
        .agg([
            pl.col("ValorPremioRetido").sum().alias("ValorPremioRetido"),
            pl.col("ValorPremioGanho").sum().alias("ValorPremioGanho"),
            pl.col("ValorRestituicao").sum().alias("ValorRestituicao"),
            pl.col("ValorComissao").sum().alias("ValorComissao"),
            pl.col("SinistroEventoValor").sum().alias("SinistroEventoValor"),
            # Para pegar o último TIPO_CANCEL baseado na DT_RFRN:
            # Ordenamos por DT_RFRN e pegamos o último valor de TIPO_CANCEL
            pl.col("TIPO_CANCEL").sort_by("DT_RFRN").last(),
            # Também pegamos a data do último cancelamento para referência
            pl.col("CertificadoDataCancelamento").last()
        ])
    )

    return dg, df_cancels

