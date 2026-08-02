# Spec 0007 — dbt sobre o gold

**Status:** concluida

## Objetivo

Transformar `local.gold.traffic_metrics` (agregacoes por janela/zona, ver
[[0004-pipeline-gold]]) em marts analiticos via dbt, abrindo a Fase 2 do roadmap
(consumo analitico, ao lado de Airflow/backfill na Fase 3 e FastAPI+mapa na Fase 4).
Primeira fatia de trabalho a introduzir dbt neste repo — decisao de adapter registrada em
[ADR 0011](../../../docs/adr/0011-dbt-duckdb-sobre-iceberg.md).

## Requisitos

1. Projeto dbt em `dbt/` na raiz do repo (`dbt_project.yml`, `profiles.yml` — sem
   segredos hardcoded, credenciais MinIO via env var como o resto do projeto).
2. `source` dbt apontando para `local.gold.traffic_metrics`, lido via DuckDB
   (`iceberg_scan` por path no S3/MinIO — ADR 0011) — não redefinir o schema aqui,
   só referenciar as colunas já produzidas pelo pipeline (`window_start`,
   `window_end`, `zone_latitude`, `zone_longitude`, `vessel_count`,
   `avg_speed_over_ground`, `ingestion_date`).
3. Camada **staging** (`stg_traffic_metrics`): 1:1 com a source, renomeia/tipa
   apenas o necessário, materializada como `view`.
4. Camada **marts**: um mart de consumo (`mart_zone_traffic_daily`) agregando
   `stg_traffic_metrics` por `zone_latitude`/`zone_longitude`/dia
   (`ingestion_date`), com `vessel_count` somado e `avg_speed_over_ground`
   ponderado pela contagem de veiculos da janela — materializado como `table`.
5. Testes genéricos dbt (`not_null`, `unique` na grain do mart, `dbt-expectations`
   se necessário para faixas de velocidade plausíveis) — mesmo espírito de
   "cobertura nos caminhos de decisão" do `CLAUDE.md`, adaptado ao dbt.
6. `dbt docs generate` funcional (descrição de source/models em `.yml`).

## Critérios de aceite

- `dbt debug` conecta com sucesso ao DuckDB configurado (extensão `iceberg` +
  `httpfs` carregadas, credenciais MinIO resolvidas via env var).
- `dbt run` materializa `stg_traffic_metrics` e `mart_zone_traffic_daily` sem erro,
  contra dados reais gravados pelo pipeline gold (mesmo MinIO/warehouse usado pelos
  testes de integração do gold).
- `dbt test` verde: grain do mart sem duplicata, colunas obrigatórias sem nulo.
- `dbt docs generate` roda sem erro e produz documentação navegável.

## Fora de escopo

- Métrica "aproximações de porto" — depende de dataset de portos brasileiros ainda
  não importado (ver [[0004-pipeline-gold]] e ADR 0010).
- Escrever os marts de volta como tabelas Iceberg — o output desta fatia fica em
  um arquivo DuckDB local (`dbt/target/*.duckdb`), consumo por BI/Fase 4 fica para
  uma fatia futura decidir como ler esse arquivo (ou promovê-lo a Postgres/Iceberg).
- Orquestração agendada (Airflow) — Fase 3, spec própria futura.
- Modelos `intermediate` — o gold já chega praticamente pronto para mart (uma
  única tabela de origem); introduzir uma camada intermediate sem uma segunda
  fonte para juntar seria abstração sem uso concreto.

## Referências

- [[0004-pipeline-gold]] — schema e semântica das colunas de origem.
- [ADR 0004 — Iceberg como formato de tabela](../../../docs/adr/0004-iceberg-como-formato-de-tabela.md)
- [ADR 0010 — Zona como grade geográfica](../../../docs/adr/0010-zona-como-grade-geografica.md)
- [ADR 0011 — dbt-duckdb como motor de leitura do gold Iceberg](../../../docs/adr/0011-dbt-duckdb-sobre-iceberg.md)
