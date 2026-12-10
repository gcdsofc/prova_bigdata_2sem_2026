output "bucket_name" {
  description = "Bucket do data lake"
  value       = terraform_data.bucket.output.name
}

output "raw_uri" {
  description = "Destino do upload da camada raw"
  value       = "s3://${terraform_data.bucket.output.name}/raw/"
}

output "glue_job_name" {
  description = "Nome do job Glue"
  value       = aws_glue_job.etl.name
}

output "glue_crawler_name" {
  description = "Nome do crawler da gold"
  value       = aws_glue_crawler.gold.name
}

output "glue_database" {
  description = "Banco do catalogo"
  value       = aws_glue_catalog_database.lake.name
}

output "athena_workgroup" {
  description = "Workgroup do Athena (vazio se desativado)"
  value       = try(aws_athena_workgroup.lake[0].name, "")
}
