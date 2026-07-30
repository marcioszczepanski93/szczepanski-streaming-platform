---
description: Executa o tasks.md de uma spec item por item, seguindo TDD red-green-refactor
---

Spec a implementar (pasta em `.claude/specs/`, ex. `0005-dark-ship-detection`): $ARGUMENTS

Você vai trabalhar essa spec tarefa por tarefa, não tudo de uma vez. Ver
[[feedback-tdd-red-green]] — o ciclo red-green-refactor é o "arroz com feijão"
deste projeto, não uma formalidade.

Passos:

1. Leia `.claude/specs/<spec>/spec.md` (o quê/por quê), `plan.md` (como) e
   `tasks.md` (checklist) por completo antes de tocar em código.
2. Identifique a primeira tarefa não marcada (`- [ ]`) em `tasks.md`. Se todas
   já estiverem marcadas, pare e informe — não há o que implementar.
3. Para essa tarefa, se ela envolve comportamento novo (função, método, caso de
   uso — não config/infra pura tipo `docker-compose.yml`):
   a. **Red** — escreva o teste primeiro. Rode só esse teste e confirme que ele
      falha pelo motivo certo (assert/comportamento ausente, não erro de
      import/sintaxe). Mostre a falha ao usuário antes de seguir.
   b. **Green** — escreva a implementação mínima para passar. Rode o teste de
      novo e confirme verde.
   c. **Refactor** — com o teste verde como rede de segurança, avalie se vale
      limpar duplicação/nome/estrutura. Rode os testes de novo se mexer em algo.
4. Se a tarefa for de infra/config sem comportamento testável isoladamente
   (subir docker-compose, criar tabela Iceberg manualmente para validar), execute
   e valide manualmente como descrito no `plan.md`/`tasks.md` — TDD não se aplica
   a esse tipo de passo, não force.
5. Marque a tarefa como `[x]` em `tasks.md` **só depois** de validada (teste
   verde ou verificação manual bem-sucedida).
6. Pare e reporte o que foi feito nessa tarefa. Pergunte se deve seguir para a
   próxima ou se o usuário quer revisar antes.
7. Quando `tasks.md` estiver com tudo marcado, sugira rodar `/sync-spec-status`
   — não rode a Definition of Done completa nem atualize o índice de specs por
   conta própria aqui, isso é o papel daquele comando.

Nunca rode comandos `git` (ver [[feedback-no-git-commands]]). Nunca marque uma
tarefa concluída sem tê-la validado de verdade.
