---
description: Sincroniza tasks.md da spec atual e o indice de specs apos a Definition of Done passar
---

Use apos terminar (ou pausar) trabalho numa spec, com a Definition of Done do
CLAUDE.md ja verificada.

Spec em questao (pasta em .claude/specs/, ou deduza pelo diff atual): $ARGUMENTS

Passos:

1. Rode `git status` e `git diff --stat` para ver o que mudou nesta sessao.
2. Rode a Definition of Done do CLAUDE.md (ruff check, ruff format --check, mypy
   --strict, pytest, lint-imports). Se algo falhar, pare aqui e reporte — nao
   marque nada como concluido.
3. Atualize `.claude/specs/<spec>/tasks.md`: marque `[x]` nas tarefas concluidas
   nesta sessao. Nao marque tarefas que nao foram de fato terminadas.
4. Atualize o `**Status:**` no topo do `spec.md` e a linha correspondente na
   tabela de `.claude/specs/README.md`, usando o vocabulario fixo (ver "Vocabulario
   de status" naquele README): `planejada` -> `em progresso` assim que a primeira
   tarefa fechar, `em progresso` -> `concluida` quando `tasks.md` estiver 100% `[x]`.
   Se a spec foi abandonada nesta sessao (mudanca de escopo, substituida por
   outra), marque `abandonada` em vez de tentar forcar `concluida` — nao apagar a
   pasta nem a linha do indice.
5. Se a spec revelou decisoes de ambiente/implementacao nao triviais (versoes de
   lib, workaround, comportamento surpreendente descoberto em teste de
   integracao), registre-as na secao "Notas de ambiente" (ou equivalente) do
   `plan.md` da propria spec — nao existe mais um `spec.md` global central para
   isso.
6. Nao commite automaticamente — reporte o resumo do que foi atualizado e
   pergunte se o usuario quer revisar antes do commit.
