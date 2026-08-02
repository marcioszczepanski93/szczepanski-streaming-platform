# Plan 0007 — dbt sobre o gold

## Decisões de design (não óbvias, com o porquê)

- **Localização do projeto dbt**: `dbt/` na raiz do repo (irmão de `src/`), não
  dentro de `src/streaming_platform/` — dbt não é código Python do pacote
  (`lint-imports`/regra hexagonal não se aplicam a ele), é um projeto próprio com
  seu próprio ciclo de vida (`dbt_project.yml`).
- **Credenciais via env var, não hardcoded em `profiles.yml`**: reaproveitar
  `MINIO_ENDPOINT`, `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` já existentes em
  `.env.example` (usar `{{ env_var("MINIO_ROOT_USER") }}` do Jinja do dbt), mesmo
  padrão de segredo-fora-do-repo já usado pelo resto do projeto.
- **Leitura por path, não por catálogo REST**: o catálogo Iceberg deste projeto é
  `hadoop` (ADR 0004/0011) — convenção de diretório, sem serviço de catálogo. A
  extensão `iceberg` do DuckDB lê uma tabela apontando para o diretório dela no S3
  (`{ICEBERG_WAREHOUSE}/gold/traffic_metrics`) e resolve a versão mais recente via
  `version-hint.text`/manifest list, sem precisar de um catálogo intermediário.
  **Risco a validar na primeira tarefa de implementação** (não confirmado por teste
  ainda neste repo): se a versão do DuckDB disponível não resolver
  automaticamente a partir do diretório da tabela, o fallback é apontar
  explicitamente para o `metadata/<versão>.metadata.json` mais recente — nesse
  caso, documentar como decisão adicional (comentário no `.sql`/`.yml`, não precisa
  de ADR novo, é detalhe de implementação local).
- **dbt `source`, não `model` de ingestão**: o gold já é produzido pelo pipeline
  Spark (fora do dbt) — dbt só consome a partir daqui. Um `source.yml` declara
  `local.gold.traffic_metrics` como fonte, não um model.
- **Materialização**: `staging` como `view` (barato, sem duplicar dado), `marts`
  como `table` (consumo repetido por BI/futura Fase 4 não deve reprocessar toda
  vez).
- **Sem camada `intermediate`**: só existe uma fonte (o gold). Introduzir
  `intermediate/` sem uma segunda fonte para combinar seria abstração sem uso
  concreto atual (proibido pelo `CLAUDE.md`).

## Arquivos (criar)

```
dbt/
  dbt_project.yml
  profiles.yml                          # credenciais via env_var(), sem segredo literal
  packages.yml                          # dbt-expectations (se usado nos testes)
  models/
    staging/
      stg_traffic_metrics.sql
      _staging__sources.yml             # source local.gold.traffic_metrics
      _staging__models.yml              # descrição + testes not_null
    marts/
      mart_zone_traffic_daily.sql
      _marts__models.yml                # descrição + testes not_null/unique na grain
  README.md                             # como rodar localmente (dbt debug/run/test)
```

`.env.example` (modificar): nenhuma variável nova necessária — reaproveita
`MINIO_*`/`ICEBERG_WAREHOUSE` existentes. Só adicionar comentário se o profile
precisar de alguma variável adicional descoberta durante a implementação (ex.: path
do arquivo DuckDB de destino).

`.gitignore` (modificar): ignorar `dbt/target/`, `dbt/logs/`,
`dbt/dbt_packages/` (artefatos locais, mesmo padrão de qualquer projeto dbt).

`README.md` (raiz, modificar): atualizar a seção "Estado" quando a spec fechar
(igual foi feito para as fatias anteriores).

## Ordem de execução

1. Validar manualmente (fora do dbt, script descartável) que a extensão `iceberg`
   do DuckDB consegue ler `local.gold.traffic_metrics` a partir do path no MinIO —
   des-risca a decisão de design acima antes de estruturar o projeto dbt em volta
   dela.
2. Scaffold do projeto dbt (`dbt_project.yml`, `profiles.yml` com `env_var()`,
   `dbt debug` verde).
3. `source.yml` + `stg_traffic_metrics` (view) + testes genéricos.
4. `mart_zone_traffic_daily` (table) + testes genéricos (grain sem duplicata).
5. `dbt docs generate` — confirmar que sobe sem erro.
6. Popular gold real via `pipeline.main(run_once=True)` (mesmo padrão do teste de
   integração de detecção) para ter dado real antes de rodar `dbt run`/`dbt test`
   ponta a ponta.
7. Atualizar `README.md` (raiz) e `.claude/specs/README.md` (índice) via
   `/sync-spec-status`.

## Verificação

Não há Definition of Done Python aqui (dbt não é código do pacote `src/`, não
passa por `ruff`/`mypy`/`lint-imports`/`pytest`). Verificação própria do dbt:

```bash
cd dbt
dbt debug                    # conectividade DuckDB + extensões carregadas
dbt run                      # materializa staging + marts
dbt test                     # testes genéricos (not_null, unique na grain)
dbt docs generate            # documentação navegável
```

Pré-requisito de dado real: `docker compose up -d` (stack local) +
`uv run --env-file .env python -m streaming_platform.composition.pipeline` (ou
`pipeline.main(run_once=True)`) rodado ao menos uma vez para o gold ter linhas.

## Notas de ambiente (descobertas na implementação)

- **JDK do `PATH` quebra o Spark local**: o ambiente de desenvolvimento tem
  `java` 26 como default (`/usr/lib/jvm/java-26-openjdk`), incompatível com
  Spark 4.0.0 — falha com `UnsupportedOperationException: getSubject is not
  supported` ao iniciar o `SparkContext`. Existe um JDK 17 instalado em
  `/usr/lib/jvm/java-17-openjdk`; rodar o pipeline localmente exige apontar
  `JAVA_HOME`/`PATH` para ele explicitamente (não é algo introduzido por esta
  spec — afeta qualquer execução local do pipeline Spark, não só dbt).
- **`iceberg_scan` por path resolveu sozinho**: a extensão `iceberg` do DuckDB
  1.10.1 encontrou a versão mais recente da tabela automaticamente a partir do
  diretório (sem precisar apontar para `metadata/<versão>.metadata.json`
  explícito) — o risco levantado na seção "Decisões de design" acima não se
  concretizou.
- **Fonte externa no dbt-duckdb via `meta.external_location`**: como o gold é
  lido por `iceberg_scan(...)` (função, não uma tabela física no catálogo do
  DuckDB), o `source` no `_staging__sources.yml` usa
  `meta.external_location` para substituir a resolução padrão de
  `schema.table` — padrão do adapter `dbt-duckdb` para fontes externas
  (parquet/csv/iceberg). Consequência: `dbt docs generate` não popula
  estatísticas de coluna do `source` no `catalog.json` (não é uma relação
  física), mas isso não impede a geração dos docs nem a navegação.
- **Grain do mart sem `dbt_utils`**: o teste `unique` na grain de
  `mart_zone_traffic_daily` usa uma chave surrogate construída por
  concatenação de string (`zone_day_key`) em vez de
  `dbt_utils.unique_combination_of_columns`, para não introduzir uma
  dependência de pacote dbt só para isso (nenhum requisito da spec pediu
  `dbt_utils`; `dbt-expectations` ficou de fora pelo mesmo motivo — os testes
  genéricos `not_null`/`unique` bastaram para os critérios de aceite).
