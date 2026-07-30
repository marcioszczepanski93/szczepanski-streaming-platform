---
description: Cria um novo ADR em docs/adr/ seguindo o formato do projeto
---

Voce vai registrar uma decisao arquitetural como ADR (ver `docs/adr/README.md` para
o padrao ja usado no projeto — Contexto -> Decisao -> Alternativas consideradas ->
Consequencias).

Decisao a registrar: $ARGUMENTS

Passos:

1. Leia `docs/adr/README.md` para o proximo numero (`NNNN`, quatro digitos) e o
   estilo de titulo (curto, kebab-case, em portugues, igual aos existentes).
2. Verifique se a decisao ja nao esta coberta por um ADR existente
   (`ls docs/adr/`) — se estiver relacionada, considere se e um novo ADR que
   supersede o anterior (ADR e imutavel uma vez aceito) em vez de editar um
   existente.
3. Se a decisao nasceu dentro do trabalho de uma spec especifica em
   `.claude/specs/`, confirme: e realmente estrutural (atravessa mais de uma spec
   ou tem consequencia de longo prazo) ou e detalhe de implementacao local (nesse
   caso, documentar no `plan.md` da spec, nao como ADR — ver CLAUDE.md).
4. Crie `docs/adr/NNNN-titulo-curto.md` com as quatro secoes: Contexto, Decisao,
   Alternativas consideradas, Consequencias (trade-offs explicitos, sem
   suavizar downsides).
5. Adicione a entrada em `docs/adr/README.md`.
6. Se alguma spec em `.claude/specs/` referencia essa area, adicione o link ao ADR
   novo na secao "Referencias" dela.
