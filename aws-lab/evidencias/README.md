# Evidências da execução no Learner Lab

Executei o fluxo completo em 09/12/2026 (16:45–17:20 UTC), na região
`us-east-1`, com o dataset de 1.000.000 de eventos (184,4 MiB na raw).
Número da conta mascarado; data e hora visíveis em todos os prints. A saída
completa dos comandos está em [`logs/`](logs/).

| # | Arquivo | Comando | O que aparece |
|---|---|---|---|
| 1 | `01-identidade.png` | `bash aws-lab/scripts/aws.sh identidade` | ARN `assumed-role/voclabs/...`, conta mascarada |
| 2 | `02-terraform-apply.png` | `terraform apply` | `Apply complete!` + outputs (bucket, job, crawler, database, workgroup) |
| 3 | `03-s3-raw.png` | `aws s3 ls .../raw/ --summarize` | 7 objetos, 184,4 MiB, uma pasta por base |
| 4 | `04-glue-succeeded.png` | `bash aws-lab/scripts/aws.sh job` | `SUCCEEDED`, 123 s, 2 × G.1X, 246 DPU-segundos |
| 5 | `05-athena01.png` … `05-athena04.png` | `bash aws-lab/scripts/aws.sh athena` | consulta em `gold_receita_por_categoria`; criação das tabelas de comparação; consultas A (JSON) e B (Parquet particionado) com bytes escaneados |
| 6 | `06-terraform-destroy.png` | `terraform destroy` | `Destroy complete! Resources: 6 destroyed.` |

Observação: a 1ª execução do job terminou `FAILED` por `SystemExit: 0`
(explicado em `docs/DECISOES.md`, seção "Encerramento do script no Glue");
corrigi o script e a 2ª execução é a do print 4.
