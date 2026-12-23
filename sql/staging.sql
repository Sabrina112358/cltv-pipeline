/* =============================================================================
   Staging da base CLTV para um parceiro.
   - TEMP_CLTV_DIM : 1 linha por certificado/endosso (atributos de cliente/produto)
   - TEMP_CLTV_FATO: 1 linha por CertificadoSID x mês (valores já somados)
   - TEMP_CLAIMS   : sinistros liquidados do parceiro
   A FATO é carregada em lotes por ano de assinatura (cada INSERT faz commit
   sozinho quando a conexão usa autocommit=True).
   Marcadores {DB_ORIGEM} e {DB_ATUARIAL} são substituídos pelo config.json.
   Parâmetros (6, na ordem): parceiro, assinatura inicial, assinatura final (AAAAMMDD),
   repetidos para os sinistros. A janela de assinatura permite carregar um ano
   por vez em parceiros grandes, para o banco de apoio não ficar sem espaço.
   ============================================================================= */
SET NOCOUNT ON;

-- TEMP_CLTV é a tabela da versão anterior; se ainda existir, só ocupa espaço
IF OBJECT_ID('TEMP_CLTV', 'U')      IS NOT NULL DROP TABLE TEMP_CLTV;
IF OBJECT_ID('TEMP_CLTV_DIM', 'U')  IS NOT NULL DROP TABLE TEMP_CLTV_DIM;
IF OBJECT_ID('TEMP_CLTV_FATO', 'U') IS NOT NULL DROP TABLE TEMP_CLTV_FATO;
IF OBJECT_ID('TEMP_CLAIMS', 'U')    IS NOT NULL DROP TABLE TEMP_CLAIMS;

-- 1. Filtro (sem vigência)
SELECT A.CertificadoId, A.CertificadoName, A.CertificadoEndossoName, A.ContratoVenda,
       A.CertificadoDataAssinatura, A.CertificadoVigenciaInicio, A.CertificadoVigenciaFim, A.OrigemDadoID,
       A.CertificadoPremio, A.ClienteId, A.parceiroid, A.ProdutoAtuarialId,
       D.ParceiroDescricaoPadronizada
INTO #STAGE_FILTER
FROM {DB_ORIGEM}.dbo.Certificado A (NOLOCK)
INNER JOIN {DB_ORIGEM}.dbo.Parceiro D (NOLOCK) ON A.parceiroid = D.ParceiroId
WHERE D.ParceiroDescricaoPadronizada = ?
  AND A.CertificadoDataAssinatura BETWEEN ? AND ?
OPTION (MAXDOP 1);

CREATE CLUSTERED INDEX IX_SF ON #STAGE_FILTER (CertificadoId, OrigemDadoID);

-- 2. Dimensão -> grava direto a TEMP_CLTV_DIM
SELECT
    A2.CertificadoSID,
    S.CertificadoEndossoName, S.CertificadoName, S.ContratoVenda, S.CertificadoDataAssinatura,
    S.CertificadoPremio, S.CertificadoVigenciaInicio, S.CertificadoVigenciaFim,
    B.ClienteCpfCnpj, B.ClienteSexo, B.ClienteEstadoCivil, C.ClienteGeografiaUF,
    S.ParceiroDescricaoPadronizada, E.CertificadoDataCancelamento,
    J.ProdutoAtuarialDescricao
INTO TEMP_CLTV_DIM
FROM #STAGE_FILTER S
INNER JOIN {DB_ORIGEM}.dbo.Cliente (NOLOCK) B ON S.ClienteId = B.ClienteId
INNER JOIN {DB_ORIGEM}.dbo.ClienteGeografia (NOLOCK) C ON S.ClienteId = C.ClienteId
LEFT JOIN {DB_ORIGEM}.dbo.CertificadoCancelamento E (NOLOCK) ON S.CertificadoId = E.CertificadoId
INNER JOIN {DB_ORIGEM}.dbo.ProdutoAtuarial J (NOLOCK) ON S.ProdutoAtuarialId = J.ProdutoAtuarialId
LEFT JOIN {DB_ATUARIAL}.dbo.Certificado A2 (NOLOCK) ON S.CertificadoName = A2.CertificadoName
    AND S.CertificadoEndossoName = A2.CertificadoEndossoName
    AND S.OrigemDadoID = A2.OrigemDadoID
OPTION (MAXDOP 1);

CREATE INDEX IX_DIM_SID  ON TEMP_CLTV_DIM (CertificadoSID);
CREATE INDEX IX_DIM_DATE ON TEMP_CLTV_DIM (CertificadoDataAssinatura) INCLUDE (CertificadoSID);

-- 3. Fato mensal, em lotes por ano de assinatura
CREATE TABLE TEMP_CLTV_FATO (
    CertificadoSID     BIGINT        NOT NULL,   -- ajuste ao tipo real
    AnoMes             INT           NOT NULL,   -- AAAAMM = DT_RFRN
    ValorPremioRetido  DECIMAL(18,2) NULL,
    ValorPremioGanho   DECIMAL(18,2) NULL,
    ValorRestituicao   DECIMAL(18,2) NULL,
    ValorComissao      DECIMAL(18,2) NULL
) WITH (DATA_COMPRESSION = PAGE);   -- remova se a versão não suportar

DECLARE @ano INT, @ano_fim INT;
-- CertificadoDataAssinatura no formato AAAAMMDD (INT), como o código original sugere
SELECT @ano = MIN(CertificadoDataAssinatura) / 10000, @ano_fim = MAX(CertificadoDataAssinatura) / 10000
FROM TEMP_CLTV_DIM WHERE CertificadoDataAssinatura > 19000101;

WHILE @ano <= @ano_fim
BEGIN
    INSERT INTO TEMP_CLTV_FATO WITH (TABLOCK)
    SELECT
        K.CertificadoSID,
        YEAR(K.DataCompetencia) * 100 + MONTH(K.DataCompetencia),   -- se INT AAAAMMDD: K.DataCompetencia / 100
        SUM(K.ValorPremioRetido),
        SUM(CASE WHEN K.ValorPremioRetido > 0 THEN K.ValorPremioRetido ELSE 0 END),
        SUM(CASE WHEN K.ValorPremioRetido < 0 THEN K.ValorPremioRetido ELSE 0 END),
        SUM(K.ValorProLabore + K.ValorAgenciamento + K.ValorCorretagem)
    FROM {DB_ATUARIAL}.fact.DetalheEmissoes K (NOLOCK)
    WHERE K.FlgAjustado IS NULL
      AND K.TipoVisaoFechamentoId = 1
      AND K.CertificadoSID IN (SELECT DISTINCT D.CertificadoSID FROM TEMP_CLTV_DIM D
                               WHERE D.CertificadoDataAssinatura / 10000 = @ano
                                 AND D.CertificadoSID IS NOT NULL)
    GROUP BY K.CertificadoSID, YEAR(K.DataCompetencia) * 100 + MONTH(K.DataCompetencia)
    OPTION (MAXDOP 1);

    SET @ano = @ano + 1;
END

CREATE CLUSTERED INDEX IX_FATO ON TEMP_CLTV_FATO (CertificadoSID, AnoMes) WITH (DATA_COMPRESSION = PAGE);

-- 4. Claims (sem filtro de vigência)
SELECT A.SinistroID, A.DataInsercaoSinistro, A.SinistroStatus,
       D.ProdutoAtuarialDescricao, C.CertificadoId, C.CertificadoName, C.ContratoVenda, C.CertificadoDataAssinatura,
       E.ParceiroDescricaoPadronizada, B.SinistroTipoEventoID, B.SinistroEventoValor, B.SinistroEventoID
INTO TEMP_CLAIMS
FROM {DB_ORIGEM}.dbo.Sinistro A
LEFT JOIN {DB_ORIGEM}.dbo.SinistroEvento B ON A.SinistroID = B.SinistroID AND A.OrigemDadoId = B.OrigemDadoId
LEFT JOIN {DB_ORIGEM}.dbo.Certificado C ON B.CertificadoID = C.CertificadoId AND B.OrigemDadoId = C.OrigemDadoId
LEFT JOIN {DB_ORIGEM}.dbo.ProdutoAtuarial D ON C.ProdutoAtuarialId = D.ProdutoAtuarialId
LEFT JOIN {DB_ORIGEM}.dbo.Parceiro E ON C.parceiroid = E.ParceiroId
WHERE E.ParceiroDescricaoPadronizada = ?
  AND C.CertificadoDataAssinatura BETWEEN ? AND ?
  AND A.SinistroStatus IN ('LIQUIDADO TOTAL', 'LIQUIDADO PARCIAL')
  AND B.SinistroTipoEventoID = 7
OPTION (MAXDOP 1);

CREATE INDEX IX_TEMP_CLAIMS_DATE ON TEMP_CLAIMS (CertificadoDataAssinatura);
