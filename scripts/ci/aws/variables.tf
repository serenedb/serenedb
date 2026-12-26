variable "account_id" {
  description = "The CI account. Kept in SSM, not in this public repository."
  type        = string
}

variable "region" {
  type    = string
  default = "eu-central-1"
}

variable "name" {
  description = "Prefix of every resource name."
  type        = string
  default     = "serenedb-ci"
}

variable "github_repository" {
  description = "The repository whose workflow runs may read and write the store."
  type        = string
  default     = "serenedb/serenedb"
}

variable "github_app_ssm_prefix" {
  description = "SSM prefix of the runners' GitHub App: id, key_base64 and webhook_secret."
  type        = string
  default     = "/ci/github-app"
}

variable "store_bucket" {
  description = "The S3 bucket of the CI store. Kept in SSM."
  type        = string
}

variable "vpc_cidr" {
  type    = string
  default = "10.40.0.0/16"
}

variable "monthly_budget_usd" {
  description = "Usage before credits."
  type        = number
  default     = 3000
}

variable "budget_emails" {
  description = "Who gets the budget alerts. Kept in SSM."
  type        = list(string)
}
