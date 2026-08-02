# dbt — marts sobre o gold

Projeto dbt que transforma `local.gold.traffic_metrics` (Iceberg, produzido pelo
pipeline Spark deste repo) em marts analíticos. Motor de leitura: DuckDB via
extensão `iceberg`, lendo o gold direto do MinIO por path (sem catálogo REST —
ver [ADR 0011](../docs/adr/0011-dbt-duckdb-sobre-iceberg.md) e
[spec 0007](../.claude/specs/0007-dbt-gold/spec.md)).

## Pré-requisitos

- Stack local no ar: `docker compose up -d` (na raiz do repo).
- Gold populado com dado real: rodar o pipeline pelo menos uma vez —
  `uv run --env-file .env python -m streaming_platform.composition.pipeline`
  (ou `pipeline.main(run_once=True)`), na raiz do repo.
- `.env` na raiz do repo com `MINIO_ENDPOINT`, `MINIO_ROOT_USER`,
  `MINIO_ROOT_PASSWORD`, `ICEBERG_WAREHOUSE` (mesmas variáveis usadas pelo
  pipeline — nenhuma nova aqui).
- dbt não é dependência do `pyproject.toml` do pacote `src/` (tem ciclo de vida
  próprio — ver decisão no `plan.md` da spec). Rodar via `uvx`, sem instalar
  nada no `.venv` do projeto:

  ```bash
  uvx --from dbt-core --with dbt-duckdb dbt <comando>
  ```

## Comandos

Sempre a partir deste diretório (`dbt/`), com as variáveis do `.env` da raiz
carregadas no ambiente:

```bash
cd dbt
set -a && source ../.env && set +a   # bash/zsh; no fish: `source ../.env` nao aplica, exportar manualmente

uvx --from dbt-core --with dbt-duckdb dbt debug   # conectividade + extensoes
uvx --from dbt-core --with dbt-duckdb dbt run     # materializa staging (view) + marts (table)
uvx --from dbt-core --with dbt-duckdb dbt test    # not_null + unique na grain do mart
uvx --from dbt-core --with dbt-duckdb dbt docs generate
uvx --from dbt-core --with dbt-duckdb dbt docs serve   # abre a documentacao navegavel
```

Saída (`target/gold.duckdb`, `target/index.html`, etc.) fica em `dbt/target/`,
ignorado pelo git — este projeto não escreve os marts de volta em Iceberg
(fora de escopo da spec 0007); consumo desse arquivo DuckDB por BI/Fase 4 fica
para uma fatia futura decidir.

## Estrutura

```
models/
  staging/
    stg_traffic_metrics.sql       # 1:1 com o source, view
    _staging__sources.yml         # source local.gold.traffic_metrics
    _staging__models.yml          # descricoes + testes not_null
  marts/
    mart_zone_traffic_daily.sql   # agregacao diaria por zona, table
    _marts__models.yml            # descricoes + testes not_null/unique na grain
```
