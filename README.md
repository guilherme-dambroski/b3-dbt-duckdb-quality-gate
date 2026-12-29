# b3-dbt-duckdb-quality-gate

[![dbt Quality Gate CI](https://github.com/guilherme-dambroski/b3-dbt-duckdb-quality-gate/actions/workflows/ci.yml/badge.svg)](https://github.com/guilherme-dambroski/b3-dbt-duckdb-quality-gate/actions/workflows/ci.yml)

Pipeline analítico de código aberto para ingestão, transformação e validação de cotações históricas da B3 e cadastros públicos de empresas, estruturado em arquitetura Medallion (`Bronze -> Silver -> Gold`) com dbt Core, DuckDB e Apache Airflow.

## Arquitetura e Stack

- **dbt Core 1.8.7:** modelagem SQL em camadas (Bronze, Silver e Gold), documentação e testes automatizados.
- **DuckDB 1.0.0:** motor OLAP embarcado para processamento local determinístico, sem custo de nuvem.
- **Apache Airflow 2.9.1:** orquestração das etapas `dbt debug`, `dbt seed`, `dbt run` e `dbt test`.
- **Docker:** empacotamento do ambiente de orquestração.
- **GitHub Actions CI:** execução automática de `dbt debug`, `dbt build` e `dbt test` a cada push ou pull request na branch `main`.

**Fluxo do pipeline:**
1. Carga dos arquivos CSV (`seeds`) no schema `seed`.
2. Transformação em camadas `bronze` (espelho bruto), `silver` (limpeza e tipagem explícita) e `gold` (dimensões, fato incremental e visão analítica `vw_cotacao`).
3. Execução dos **17 testes automatizados (`dbt test`)** como quality gate antes do consumo em BI.
4. Promoção dos dados validados para consumo analítico (Power BI, DBeaver ou consultas SQL diretas).

## Estrutura do Repositório

```text
.
├── .github/workflows/ci.yml   # Workflow de CI (dbt debug, build e test em DuckDB)
├── neoway_dbt/                # Projeto dbt-duckdb (diretório preservado para compatibilidade com a DAG)
│   ├── models/bronze/         # Ingestão bruta a partir dos seeds
│   ├── models/silver/         # Limpeza, padronização de CNPJ e tipagem
│   ├── models/gold/           # dim_empresa, dim_calendario, fact_cotacao e vw_cotacao
│   └── seeds/                 # Bases CSV com delimitador ';'
├── neoway_airflow/            # DAGs e docker-compose para orquestração local com Airflow
├── utils/                     # Validações SQL manuais e documentação técnica da investigação
└── requirements.txt           # Dependências Python (dbt-core, dbt-duckdb, duckdb)
```

> Os diretórios `neoway_dbt/` e `neoway_airflow/` mantêm o nome original para preservar compatibilidade com os paths configurados no `docker-compose.yaml`, `profiles.yml` e na DAG do Airflow.

## Execução Local (Python + DuckDB)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cd neoway_dbt
dbt debug --profiles-dir . --target dev
dbt build --profiles-dir . --target dev
dbt test --profiles-dir . --target dev
```

## Execução via Docker e Airflow

```bash
cd neoway_airflow
docker compose up -d --build
```

Acesse `http://localhost:8080` e ative a DAG de orquestração (`dbt_orchestration_dag.py`).

## Integração Contínua (Quality Gate CI)

O workflow [.github/workflows/ci.yml](.github/workflows/ci.yml) é disparado automaticamente em pushes e pull requests para `main`:
- Configura Python 3.12 e instala exatamente as versões fixadas em `requirements.txt`.
- Executa `dbt debug --profiles-dir . --target dev`.
- Executa `dbt build --profiles-dir . --target dev` (7 seeds, 18 modelos e 17 testes).
- Executa `dbt test --profiles-dir . --target dev` para confirmar a aprovação integral do quality gate.

## Quality Gate: 17 Testes Automatizados (`dbt test`)

Cada execução roda **17 testes de qualidade** distribuídos entre as camadas Silver e Gold (`17/17 PASS` no CI atual):

- **Camada Silver (10 testes):** checagens `not_null` e `unique` nas chaves de cotações, empresas listadas e tabelas auxiliares de CNPJ (`sv_cotacoes_bolsa`, `sv_empresas_bolsa`, `sv_df_empresas`, `sv_empresas_nivel_atividade`, `sv_empresas_porte`, `sv_empresas_saude_tributaria` e `sv_empresas_simples`).
- **Camada Gold (7 testes):** `unique` e `not_null` em `dim_empresa.cnpj`, `unique` e `not_null` em `dim_calendario.dt_calendario`, `not_null` em `fact_cotacao.dt_pregao` e `fact_cotacao.cd_acao_rdz`, além de **1 teste de integridade referencial** (`relationships` entre `fact_cotacao.cnpj` e `dim_empresa.cnpj`, configurado com `severity: warn`).

Resumo: **16 checagens críticas (`not_null`/`unique`) + 1 checagem referencial (`relationships`, `severity: warn`) = 17 testes por execução.**

**Validações manuais complementares:**
- `utils/validacoes_dbeaver.sql`: 12 queries SQL para auditoria ad-hoc no `dev.duckdb` via DBeaver.

## Problema Real Resolvido: Duplicidade de CNPJ Zerado

**Sintoma:** o teste `unique_dim_empresa_cnpj` falhou ao detectar o valor `00000000000000` repetido 66 vezes em `dim_empresa`, gerando **80.080 linhas espúrias** por explosão de join na visão final `vw_cotacao`.

**Decisão:** manter a rastreabilidade integral nas bases `seed`, `bronze` e `silver`, e aplicar o filtro de conformidade diretamente na construção de `dim_empresa.sql`:

```sql
where cnpj is not null and cnpj <> '00000000000000'
```

**Resultado:** inflação de 80.080 registros bloqueada antes da publicação para BI e **17/17 testes aprovados** no `dbt build` local e no GitHub Actions CI. Detalhes completos em [utils/investigacao_cnpj_zerado.md](utils/investigacao_cnpj_zerado.md).

## Ajustes na View Final (`vw_cotacao`)

Durante a revisão da camada de consumo `vw_cotacao`, colunas vazias, redundantes ou sem utilidade analítica foram removidas e as métricas principais ganharam nomes mais diretos:

### 1. Remoção de colunas sem valor analítico
- **nm_segmento_b3:** veio 100% nulo nas bases, não serve para cortes nem filtros.
- **vl_mlh_oft_compra** e **vl_mlh_oft_venda:** dados de ofertas no book, fora do escopo dos indicadores.
- **tx_cnpj** e **vl_cnpj:** duplicações do identificador que já existe limpo como `cnpj`.
- **prazot, moeda_ref, especi, tp_reg, tp_merc:** metadados da B3 que não afetam os indicadores analisados.
- **dt_vnct_opc, vl_exec_opc, in_opc:** campos de opções; o recorte trata exclusivamente de ações.
- **created_at, updated_at, __index_level_0__:** metadados técnicos sem utilidade analítica.
- **endereco_municipio, endereco_mesorregiao, endereco_cep:** granularidade desnecessária frente a UF e região.

### 2. Renomeação orientada ao negócio
Campos como `vl_fechamento`, `vl_medio` e `vl_volume` foram renomeados para `preco_fechamento`, `preco_medio` e `volume_financeiro`, facilitando a leitura no BI sem depender de glossário técnico de abreviações.

---

Guilherme Dambroski | Dados, BI e Analytics Engineering
