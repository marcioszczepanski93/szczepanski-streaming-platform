---
description: Cria uma nova spec (spec.md + plan.md + tasks.md) em .claude/specs/
---

Voce vai criar uma nova spec seguindo o modelo SDD deste projeto (ver
`.claude/specs/README.md`).

Argumento do usuario (nome curto da feature/fatia, kebab-case): $ARGUMENTS

Passos:

1. Leia `.claude/specs/README.md` (indice + roadmap) e `README.md` da raiz do
   repo (visao de produto) para entender o contrato global e o proximo numero de
   sequencia livre em `.claude/specs/` (`NNNN`, quatro digitos, incremental).
2. Se o pedido do usuario for ambiguo sobre escopo (o que entra vs. fica de fora
   desta fatia), pergunte antes de escrever — nao especule escopo.
3. Crie `.claude/specs/NNNN-<nome>/spec.md` com `**Status:** planejada` logo no
   topo (vocabulario fixo — ver `.claude/specs/README.md`), depois: Objetivo,
   Requisitos (numerados), Criterios de aceite, Fora de escopo, Referencias (link
   para ADRs relevantes e specs relacionadas — nunca duplicar o texto delas, so
   referenciar).
4. Crie `.claude/specs/NNNN-<nome>/plan.md` com: Decisoes de design (so as nao
   obvias, com o porque), Arquivos (criar/modificar), Ordem de execucao,
   Verificacao (comandos exatos da Definition of Done do CLAUDE.md).
5. Crie `.claude/specs/NNNN-<nome>/tasks.md` como checklist markdown
   (`- [ ] tarefa`), derivado da "Ordem de execucao" do plan.md.
6. Adicione uma linha na tabela de `.claude/specs/README.md`.
7. Nao implemente nada ainda — so a spec. Pergunte ao usuario se deve prosseguir
   para a implementacao seguindo `tasks.md`.
