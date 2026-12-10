variable "region" {
  description = "Regiao AWS (o Learner Lab so permite us-east-1)."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = var.region == "us-east-1"
    error_message = "O AWS Academy Learner Lab exige us-east-1."
  }
}

variable "lab_role_arn" {
  description = "ARN da LabRole do Learner Lab (ex.: arn:aws:iam::<conta>:role/LabRole). Nao criamos roles."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:role/LabRole$", var.lab_role_arn))
    error_message = "Informe o ARN completo da LabRole: arn:aws:iam::<12 digitos>:role/LabRole."
  }
}

variable "bucket_name" {
  description = "Nome globalmente unico do bucket do data lake (ex.: mercadofacil-<ra>-lake)."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.bucket_name))
    error_message = "Nome de bucket S3 invalido (3-63 caracteres, minusculas, numeros, ponto e hifen)."
  }
}

variable "ambiente" {
  description = "Rotulo do ambiente (tag)."
  type        = string
  default     = "learner-lab"
}

variable "prefixo" {
  description = "Prefixo dos nomes de recursos do Glue."
  type        = string
  default     = "mercadofacil"
}

variable "glue_worker_type" {
  description = "Tipo de worker do Glue (G.1X = 4 vCPU, 16 GB, 1 DPU)."
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Numero de workers do Glue (1 driver + executores)."
  type        = number
  default     = 2
}

variable "glue_timeout_minutes" {
  description = "Timeout do job (protege contra custo de execucao travada)."
  type        = number
  default     = 30
}

variable "criar_workgroup_athena" {
  description = "Cria um workgroup do Athena com resultados no proprio bucket."
  type        = bool
  default     = true
}
