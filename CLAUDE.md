# CLAUDE.md

> Instruções operacionais para o Claude Code neste repositório. Não é documentação
> para humanos: cada linha existe para alterar o comportamento do agente. Mantenha
> conciso; remova qualquer regra que não mude o que o agente faz.

## Contexto do projeto

- **Nome:** szczepanski-streaming-platform
- **Propósito (uma linha):** processamento AIS em tempo real que detecta embarcações "no escuro" (transponder desligado) na costa brasileira.
- **Papel no ecossistema:** terceiro pilar — streaming end-to-end (ingestão WebSocket → Kafka → Spark Structured Streaming → lakehouse Iceberg + serving PostgreSQL). Complementa data-platform (batch) e dbt-platform (analítico).
- **Runtime:** Python 3.12 (gerenciado com `uv`). Spark 4.x, Kafka (KRaft), Iceberg/MinIO, PostgreSQL via docker-compose.
- **Fonte da verdade:** `spec.md` (escopo e contratos) e `docs/adr/` (decisões). Arquitetura **Kappa** (ADR 0003), formato **Iceberg** (ADR 0004), hexagonal sobre Spark (ADR 0009).

## Comandos

> O agente deve usar estes comandos exatos; não inferir alternativas.

- Instalar dependências: `uv sync`
- Subir a stack: `docker compose up -d` (Kafka KRaft, Spark standalone, MinIO, PostgreSQL)
- Rodar o ingestion adapter: `uv run python -m streaming_platform.composition.ingestion`
- Submeter o job de streaming ao cluster: `uv run python -m streaming_platform.composition.pipeline`
- Testes: `uv run pytest`
- Teste único: `uv run pytest <caminho>::<teste> -q`
- Lint + format: `uv run ruff check .` e `uv run ruff format .`
- Type-check: `uv run mypy --strict .`
- Teste de arquitetura (regra de dependência): `uv run lint-imports`
- Subir ambiente local: `docker compose up -d`
- Migrations (quando aplicável): gerar `uv run alembic revision --autogenerate -m "<msg>"`; aplicar `uv run alembic upgrade head`

## Definition of Done (verificar antes de concluir qualquer tarefa)

Uma tarefa só está concluída quando, nesta ordem:

1. `ruff check` e `ruff format` sem pendências.
2. `mypy --strict` sem erro e sem `Any` não justificado.
3. `pytest` verde, incluindo teste novo cobrindo a mudança.
4. `lint-imports` verde (regra hexagonal intacta).
5. Decisão não trivial registrada como ADR (ver abaixo).

Não declarar uma tarefa pronta sem rodar estes comandos. Se algum falhar, corrigir antes de prosseguir.

## Arquitetura — regra de dependência (hexagonal)

Estrutura em `domain/`, `application/`, `adapters/`, `infrastructure/`. A regra de
dependência é inviolável e validada no CI:

- `domain/` não importa nada de fora de `domain/`. Sem I/O, sem framework, sem libs de infra.
- `application/` (use cases) depende de `domain/` e de **ports** (interfaces), nunca de `adapters/` ou `infrastructure/`.
- **Ports** são `typing.Protocol` (PEP 544), definidos junto do domínio/aplicação que os consome.
- `adapters/` implementam ports; são injetados na composition root.
- Instanciação concreta e wiring ocorrem apenas na composition root (`main`/entrypoint).

## Convenções de código

- **SOLID e Clean Code** como padrão. Responsabilidade única por módulo/classe.
- **Type hints obrigatórios.** `mypy --strict` deve passar; `Any` só com comentário justificando.
- **Value objects** como dataclasses (frozen quando fizerem sentido).
- **Injeção de dependência** explícita via construtor; sem service locator, sem singletons globais.
- Comentários explicam **por quê**, não **o quê**. Sem abstração prematura.
- **Idempotência** como requisito de design em qualquer escrita ou processamento repetível.

## Testes

- **Escreva o teste antes ou junto da implementação**, não depois como formalidade.
- Domínio e use cases são testados **sem** infra: mocks via tipagem estrutural (implementar o Protocol), sem herdar de classe base.
- Testes de integração isolados por marcador (`integration`, `slow`); não rodam por padrão no loop rápido.
- Cobertura de branch nos caminhos de decisão; não perseguir 100% cego.

## ADRs (Architecture Decision Records)

- Toda decisão não trivial vira um ADR numerado em `docs/adr/NNNN-titulo.md`.
- Formato: contexto, decisão, alternativas consideradas, consequências.
- Antes de introduzir uma dependência nova ou um padrão novo, registrar o ADR.

## Proibições (nunca fazer)

- **Nunca** commitar segredos, credenciais ou `service-account.json`. Segredos vêm de `.env` local ou secrets manager.
- **Nunca** importar `adapters/` ou `infrastructure/` dentro de `domain/` ou `application/`.
- **Nunca** alterar schema de banco à mão; toda mudança de schema é uma migration Alembic revisada.
- **Nunca** introduzir `Any` não justificado, `# type: ignore` sem comentário, ou silenciar o mypy para "passar".
- **Nunca** criar abstração sem uso concreto atual (sem "flexibilidade" especulativa).
- **Nunca** declarar tarefa concluída sem rodar a Definition of Done.
- **Nunca** editar `uv.lock` à mão; alterar dependências via `uv`.
- **Nunca** fazer commit direto de mudança grande sem os checks verdes.

## Preferências de interação

- Comunicação objetiva, sem emojis.
- Ao propor mudança arquitetural relevante, apresentar o trade-off e aguardar decisão antes de implementar.
- Preferir editar arquivos existentes a criar novos quando equivalente.
