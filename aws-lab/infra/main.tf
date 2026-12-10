locals {
  bucket      = var.bucket_name
  s3_base     = "s3://${var.bucket_name}"
  job_script  = "scripts/etl_job.py"
  gold_tables = ["receita_por_categoria", "funil_por_categoria", "receita_diaria", "sentimento_por_produto"]
}

# -----------------------------------------------------------------------------
# Bucket S3 privado.
# O recurso nativo aws_s3_bucket e bloqueado por SCP no Learner Lab (ele chama
# APIs de leitura de configuracao do bucket que a SCP nega). Alternativa:
# terraform_data (nucleo do Terraform) + AWS CLI, que chama apenas
# CreateBucket / PutPublicAccessBlock / PutBucketEncryption, e um provisioner
# de destroy que ESVAZIA e REMOVE o bucket (aws s3 rb --force).
# Justificativa completa em aws-lab/nuvem.md.
# -----------------------------------------------------------------------------
resource "terraform_data" "bucket" {
  input = {
    name   = local.bucket
    region = var.region
  }

  provisioner "local-exec" {
    interpreter = ["bash", "-c"]
    command     = <<-EOT
      set -euo pipefail
      if ! aws s3api head-bucket --bucket "${self.input.name}" 2>/dev/null; then
        aws s3api create-bucket --bucket "${self.input.name}" --region "${self.input.region}"
        aws s3api wait bucket-exists --bucket "${self.input.name}"
      fi
      aws s3api put-public-access-block --bucket "${self.input.name}" \
        --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
      aws s3api put-bucket-encryption --bucket "${self.input.name}" \
        --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
    EOT
  }

  provisioner "local-exec" {
    when        = destroy
    interpreter = ["bash", "-c"]
    command     = "aws s3 rb \"s3://${self.input.name}\" --force"
  }
}

# Script do job enviado ao bucket (PutObject e permitido no Lab).
resource "aws_s3_object" "job_script" {
  bucket = local.bucket
  key    = local.job_script
  source = "${path.module}/../job/etl_job.py"
  etag   = filemd5("${path.module}/../job/etl_job.py")

  depends_on = [terraform_data.bucket]
}

# -----------------------------------------------------------------------------
# Catalogo de dados
# -----------------------------------------------------------------------------
resource "aws_glue_catalog_database" "lake" {
  name        = "${var.prefixo}_lake"
  description = "Data lake da MercadoFacil (gold catalogada pelo crawler)"
}

# -----------------------------------------------------------------------------
# Job Glue (Spark, Glue 4.0) usando a LabRole por ARN
# -----------------------------------------------------------------------------
resource "aws_glue_job" "etl" {
  name              = "${var.prefixo}-etl"
  role_arn          = var.lab_role_arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = var.glue_timeout_minutes
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "${local.s3_base}/${aws_s3_object.job_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--raw_path"                         = "${local.s3_base}/raw"
    "--events_path"                      = "${local.s3_base}/raw/events/"
    "--products_path"                    = "${local.s3_base}/raw/products/"
    "--reviews_path"                     = "${local.s3_base}/raw/reviews/"
    "--lake_path"                        = local.s3_base
    "--TempDir"                          = "${local.s3_base}/tmp/"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--job-bookmark-option"              = "job-bookmark-disable"
  }

  execution_property {
    max_concurrent_runs = 1
  }
}

# -----------------------------------------------------------------------------
# Crawler apontando para a camada gold (uma tabela por pasta)
# -----------------------------------------------------------------------------
resource "aws_glue_crawler" "gold" {
  name          = "${var.prefixo}-gold-crawler"
  role          = var.lab_role_arn
  database_name = aws_glue_catalog_database.lake.name
  table_prefix  = "gold_"

  dynamic "s3_target" {
    for_each = local.gold_tables
    content {
      path = "${local.s3_base}/gold/${s3_target.value}/"
    }
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "DEPRECATE_IN_DATABASE"
  }

  depends_on = [terraform_data.bucket]
}

# -----------------------------------------------------------------------------
# Athena: workgroup com resultados no proprio bucket
# -----------------------------------------------------------------------------
resource "aws_athena_workgroup" "lake" {
  count         = var.criar_workgroup_athena ? 1 : 0
  name          = "${var.prefixo}-wg"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false

    result_configuration {
      output_location = "${local.s3_base}/athena-results/"
    }
  }

  depends_on = [terraform_data.bucket]
}
