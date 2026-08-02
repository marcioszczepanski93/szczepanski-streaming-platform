# Tasks — 0007-dbt-gold

- [x] Validar leitura da tabela `local.gold.traffic_metrics` via extensão `iceberg`
      do DuckDB num script descartável (des-risca a decisão do ADR 0011 antes do
      scaffold)
- [x] Scaffold do projeto dbt (`dbt_project.yml`, `profiles.yml` via `env_var()`,
      `packages.yml` se necessário) — `dbt debug` verde
- [x] `_staging__sources.yml` (source `local.gold.traffic_metrics`) +
      `stg_traffic_metrics.sql` (view) + testes genéricos (`not_null`)
- [x] `mart_zone_traffic_daily.sql` (table) + `_marts__models.yml` (testes
      `not_null`/`unique` na grain zona+dia)
- [x] `dbt docs generate` funcional
- [x] `.gitignore`: ignorar `dbt/target/`, `dbt/logs/`, `dbt/dbt_packages/`
- [x] Popular gold real (`pipeline.main(run_once=True)` contra a stack docker) e
      rodar `dbt run` + `dbt test` ponta a ponta contra dado real
- [x] `dbt/README.md` (como rodar localmente)
- [x] Atualizar `README.md` (raiz, seção "Estado") e `.claude/specs/README.md`
      (índice) via `/sync-spec-status`
