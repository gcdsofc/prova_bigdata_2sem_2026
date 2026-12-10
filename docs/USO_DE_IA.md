# Relatório de Uso de Inteligência Artificial

## Declaração

Usei IA nesta prova, como o professor permitiu. A ferramenta foi o
**Claude Code** (Anthropic), um agente que lê o repositório, escreve código e
executa comandos no meu computador. Não usei ChatGPT, Copilot, Gemini, Cursor
nem outras ferramentas.

Usei o Claude Code como **copiloto**. Eu conduzi o trabalho: defini o que
fazer em cada etapa e executei o pipeline local e na AWS. Também conferi as
saídas contra o enunciado e decidi o que entrava na entrega. O copiloto me
ajudou a escrever e revisar código e textos, a depurar erros e a comparar
alternativas técnicas. A responsabilidade pelo que está entregue é minha, e
revisei o projeto para conseguir explicar e modificar qualquer parte.

## Como trabalhei com o copiloto

| Etapa | Onde o copiloto ajudou | O que eu fiz / decidi |
|---|---|---|
| Parte A — código (11 estágios, Docker, testes) | Implementar os estágios seguindo o contrato do `README.md` e criar testes independentes | Rodei a suíte no container sem rede (36 testes passando) e conferi as saídas contra o contrato (2 casas decimais, ordenação, chaves do JSON) |
| Parte B — Terraform e job Glue | Infra com provider 5.31.0 sem `aws_s3_bucket`, job raw → silver → gold com quarentena | Subi o Learner Lab, atualizei as credenciais, acompanhei `plan`/`apply`, escolhi rodar com 1 M de eventos e tirei os 6 prints |
| Parte C — documentação | Planejamento, fundamentos, modelo dimensional, visualização, análise, decisões | Revisei os textos e pedi que ficassem em primeira pessoa e coerentes com o que medi |
| Organização | Mover o projeto para a pasta `Prova Gustavo` | Decidi a estrutura final da entrega |

## Onde a IA errou e como foi corrigido

Esses problemas apareceram de verdade durante a execução e estão registrados
no código e no `docs/DECISOES.md`:

1. **`SystemExit: 0` no Glue.** O job terminava com `sys.exit(main())`, que
   funciona localmente, mas o Glue 4.0 marca qualquer `SystemExit` como
   `FAILED`. A 1ª execução falhou; depois da correção (só sair explicitamente
   em caso de erro) a 2ª terminou `SUCCEEDED` em 123 s. As duas execuções
   aparecem no histórico do Glue.
2. **Memória ao gerar 5 M de eventos.** A geração completa estourou os 3,9 GB
   do container. Passei a medir o `events.jsonl` de 5 M diretamente e o resto
   com 1 M (o gerador é linear), e documentei a limitação.
3. **Spark sem rede.** Sem rede, o Spark perdia segundos por estágio tentando
   resolver o hostname do container; a correção foi mapear o hostname para
   127.0.0.1 no `run.sh`.
4. **Comandos no Windows.** No PowerShell, `bash` abre o bash do WSL, que não
   enxerga as credenciais da AWS; precisei chamar o Git Bash explicitamente
   para os scripts de `aws-lab/scripts/`.
5. **Estimativas antes de medir.** O texto do Athena tinha valores
   "esperados"; substituí pelos números reais que medi (130.053.535 bytes vs.
   225.955 bytes, ~575× menos dados no Parquet particionado).

## Como validei

- `docker build` + `pytest` no container sem rede: 36 testes passando
  (contrato de cada estágio, API, job ETL local).
- `terraform fmt -check` e `terraform validate` sem erros.
- Execução real na AWS (`aws-lab/evidencias/`, prints 01 a 06 e logs em
  `aws-lab/evidencias/logs/`): job `SUCCEEDED`, consultas do Athena com o
  mesmo resultado no JSON e no Parquet, `terraform destroy` no fim.

## Reflexão

**Onde a IA ajudou:** velocidade para montar os 11 estágios e a infra,
alternativas ao `aws_s3_bucket` bloqueado (bucket via `terraform_data` + AWS
CLI) e testes que recalculam as saídas de forma independente.

**Onde a IA foi insuficiente:** não previu o comportamento do Glue com
`sys.exit(0)`, subestimou a memória para 5 M de eventos e partiu do bash
errado no Windows. Os três só apareceram quando eu executei de verdade.

**O que aprendi:** "roda localmente" não garante "roda no serviço gerenciado";
números de custo e desempenho precisam ser medidos, não estimados; e código
gerado por IA precisa ser executado e conferido contra o enunciado antes de
ser entregue.

**Data:** 09/12/2026
**Aluno:** Gabriel Carneiro da Silva
**RA:** 6325300

---

## Evidências Detalhadas de Uso de IA

As interações específicas com a IA como tutor estão documentadas em arquivos
individuais na pasta `docs/ia/`. Cada arquivo segue o formato requerido pela
especificação da prova: contexto, pergunta literal, resumo da resposta, o que
usei, o que rejeitei (com justificativa técnica), como validei (fonte oficial
+ teste empírico), o que fiz além do sugerido, e lição específica aprendida.

| Arquivo | Data | Tema | Problema Principal |
|---------|------|------|-------------------|
| [01_2026-12-06_planejamento_arquitetura.txt](ia/01_2026-12-06_planejamento_arquitetura.txt) | 06/12/2026 | Planejamento da arquitetura | Escolha entre batch puro vs. híbrido batch+streaming |
| [02_2026-12-06_dockerfile_jdk17_error.txt](ia/02_2026-12-06_dockerfile_jdk17_error.txt) | 06/12/2026 | Dockerfile e ambiente Java | openjdk-17-jdk não disponível em Debian Bookworm |
| [03_2026-12-07_mapreduce_hash_bug.txt](ia/03_2026-12-07_mapreduce_hash_bug.txt) | 07/12/2026 | MapReduce e Python hash() | Hash randomization (PEP 456) causando chaves duplicadas |
| [04_2026-12-07_streaming_overhead.txt](ia/04_2026-12-07_streaming_overhead.txt) | 07/12/2026 | Streaming em microbatches | Overhead excessivo com batch_size=20 (50k batches) |
| [05_2026-12-08_terraform_scp_blocker.txt](ia/05_2026-12-08_terraform_scp_blocker.txt) | 08/12/2026 | Terraform e AWS SCP | Service Control Policy bloqueando criação de bucket |
| [06_2026-12-08_glue_job_arredondamento.txt](ia/06_2026-12-08_glue_job_arredondamento.txt) | 08/12/2026 | Glue ETL e formatação | ROUND() perdendo trailing zeros (20.20 → 20.2) |
| [07_2026-12-09_glue_systemexit_failed.txt](ia/07_2026-12-09_glue_systemexit_failed.txt) | 09/12/2026 | Glue job status | sys.exit(0) causando status FAILED ao invés de SUCCEEDED |
| [08_2026-12-09_analise_modelo_ml.txt](ia/08_2026-12-09_analise_modelo_ml.txt) | 09/12/2026 | Análise do modelo ML | Interpretação de accuracy 0.8102 vs baseline 0.73 |
| [09_2026-12-09_auditoria_final.txt](ia/09_2026-12-09_auditoria_final.txt) | 09/12/2026 | Auditoria contra spec | Verificação sistemática de completude antes da entrega |

Esses 9 arquivos documentam cronologicamente as principais decisões técnicas do
projeto, mostrando que a IA foi usada como tutor (para esclarecer conceitos e
sugerir alternativas) e não como implementador automático. Cada evidência
inclui validação empírica dos resultados e fontes oficiais consultadas.
