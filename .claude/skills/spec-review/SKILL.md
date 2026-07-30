---
name: spec-review
description: Revisa uma spec (spec.md + plan.md + tasks.md) em .claude/specs/ deste repo antes da implementacao comecar — verifica criterios de aceite testaveis, ausencia de scope creep, referencias corretas a ADR (sem duplicacao) e ordem de execucao coerente. Use depois de /new-spec e antes de /implement-spec, ou sempre que o usuario pedir para "revisar a spec", "checar o plano" ou "essa spec ta pronta pra implementar?".
---

# Spec review

Revisao de uma spec do modelo SDD (`.claude/specs/NNNN-nome/`) antes de virar
codigo. Isto NAO e revisao de codigo (isso e `/code-review` ou `simplify`) — e
revisao de planejamento: pegar problema de escopo, ambiguidade ou decisao mal
justificada antes que vire trabalho de implementacao desperdicado.

## Como revisar

Leia `spec.md`, `plan.md` e `tasks.md` da spec indicada (ou a mais recente sem
`Status: concluida`/`abandonada` se nao especificado) e cheque, nesta ordem:

1. **Criterios de aceite sao verificaveis.** Cada criterio em "Criterios de
   aceite" tem que dar pra checar objetivamente (teste, comando, observacao
   concreta) — nao "pipeline mais robusto" ou "deteccao melhorada" sem numero/
   comportamento especifico.
2. **Fora de escopo esta de fato fora.** Releia "Requisitos" contra "Fora de
   escopo" — se algum requisito exige, na pratica, algo listado como fora de
   escopo, a spec tem uma contradicao interna (scope creep silencioso).
3. **Sem duplicacao de ADR.** Se a spec descreve uma decisao estrutural em
   prosa (justificando uma escolha de arquitetura/tecnologia — ex.: Kappa vs.
   Lambda, Iceberg vs. Delta, uso de `transformWithState`) em vez de referenciar
   um ADR existente ou marcar que um ADR novo e necessario, aponte isso — a
   decisao deveria estar em `docs/adr/`, nao reexplicada aqui.
4. **`plan.md` tem verificacao real.** A secao "Verificacao" do `plan.md` deve
   citar os comandos exatos da Definition of Done do `CLAUDE.md` (`uv run ruff
   check`, `uv run ruff format --check`, `uv run mypy --strict`, `uv run pytest`,
   `uv run lint-imports`) — nao "rodar os testes" generico. Se a fatia mexe em
   `domain/`/`application/`, confirme que a regra hexagonal (`lint-imports`) esta
   coberta.
5. **`tasks.md` reflete a ordem de execucao do `plan.md`.** Cada item de "Ordem
   de execucao" deveria virar uma ou mais tarefas checkable; tarefa orfa (sem
   correspondencia no plano) ou passo do plano sem tarefa correspondente sao
   ambos sinais de desalinhamento.
6. **Referencias resolvem.** Todo link pra ADR ou spec relacionada aponta pra
   arquivo que existe de fato.

## Saida

Reporte em lista curta: o que esta OK (nao precisa detalhar), e o que precisa de
ajuste antes de implementar — cada apontamento com o arquivo/secao especifico e
a mudanca sugerida. Se nada precisar de ajuste, diga isso diretamente em vez de
inventar nitpick para preencher a resposta. Nao edite a spec sozinho: pergunte
antes de aplicar qualquer correcao.
