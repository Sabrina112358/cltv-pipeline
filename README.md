# Base CLTV

Gera a base de CLTV por parceiro a partir do SQL Server: staging no banco,
transformação em Polars e saída em CSV (por parceiro e consolidada).

## Estrutura

| Caminho | O que faz |
| --- | --- |
| `sql/staging.sql` | Cria `TEMP_CLTV_DIM` (1 linha por certificado), `TEMP_CLTV_FATO` (certificado × mês, valores somados) e `TEMP_CLAIMS` |
| `cltv/pipeline.py` | Orquestra: staging, escolha do tamanho do lote, transformação por lote, de-para de produto por parceiro e consolidação em streaming |
| `cltv/transform.py` | Regras de negócio: flags, classificação de cancelamento, pricing e agregação final (`dg`) |
| `tests/` | Teste de equivalência com dados sintéticos contra a versão anterior (`reference_original.py`) |

## Como rodar

```bash
pip install -r requirements.txt
cp config.example.json config.json   # preencha conexões, pastas, bancos e parceiros
python -m cltv.pipeline
```

As conexões e a pasta de saída também podem vir de variáveis de ambiente:
`CLTV_CONN_PYODBC`, `CLTV_CONN_CX`, `CLTV_CONN_CX_CLAIMS`, `CLTV_OUTPUT_DIR` e `CLTV_CONFIG`
(caminho do config). O `config.json` está no `.gitignore` e não deve ser versionado.

## Decisões de desenho

- **DIM + FATO mensal no SQL:** os atributos de cliente e produto não se repetem a cada competência, e os valores já chegam somados por mês. A desvantagem é perder o dia da `DataCompetencia`, que as análises não usam (o eixo é `DT_RFRN`).
- **Carga da FATO por ano de assinatura, com `autocommit`:** o log de transação não acumula a carga inteira. A desvantagem é ter mais idas ao banco.
- **Expansão só até o evento:** cada certificado gera linhas mensais da assinatura até o maior entre cancelamento, último prêmio e último sinistro. Daí até hoje, as linhas são somadas por grupo (entradas e saídas acumuladas), porque nesses meses tudo é constante. O `dg` fica idêntico ao da expansão completa, com bem menos memória. A desvantagem é a lógica ser menos óbvia, e por isso existe o teste de equivalência.
- **Lote definido por linhas expandidas estimadas**, e não por linhas da tabela SQL.
- **Parceiros grandes ano a ano (`parceiros_ano_a_ano` no config):** o staging é refeito para cada ano de assinatura (carrega o ano, processa e passa para o próximo). O espaço ocupado no banco de apoio fica limitado a um ano. A desvantagem é varrer a tabela de certificados uma vez por ano, e regras que cruzam anos (REFIN, último produto do contrato) só enxergam o ano corrente.
- **Staging apagado ao fim de cada parceiro**, inclusive a `TEMP_CLTV` da versão anterior, se ainda existir.

## Pontos em aberto

- Regras que dependem do lote (REFIN, produtos com pagamento mensal, último produto do contrato) ainda são calculadas dentro de cada lote. O resultado pode variar conforme o modo (único, anual ou mensal).
- Quando há mais de uma `DataCompetencia` no mesmo mês para o mesmo certificado, a versão anterior não é determinística e pode contar em dobro.
- Os limites de lote em `config.json` precisam ser calibrados com execuções reais.

## Teste

```bash
python tests/test_equivalence.py 6   # compara dg e df_cancels com a versão anterior
python tests/bench.py old 150000 180 # memória e tempo (old | new, nº contratos, meses)
```
