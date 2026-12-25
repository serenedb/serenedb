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

variable "runner_instance_types" {
  description = "16 vCPU, like the test VMs the shard timings come from, 128 GiB, since a tsan shard runs out of 64, and rarely reclaimed as spot, since a reclaimed VM fails its job."
  type        = list(string)
  default     = ["r8a.4xlarge"]
}

variable "runners_maximum_count" {
  type    = number
  default = 20
}

variable "runner_labels" {
  type    = list(string)
  default = ["linux-amd64", "test-s3"]
}

variable "runner_group_name" {
  type    = string
  default = "org-default"
}

variable "runner_disk_gb" {
  type    = number
  default = 150
}

variable "runner_idle_minutes" {
  description = "A runner is terminated once it has run and stayed idle this long: GitHub's busy flag lags a job's assignment, so one idle reading is no proof."
  type        = number
  default     = 3
}

variable "build_pools" {
  description = <<-EOT
    The AWS build VMs of each architecture, which take the build jobs no build box took: their labels (the
    benchmarks of the boxes also ask for lan, so they never land here), 32 vCPU, as many as a box gives a build, so
    that the account's spot vCPU quota holds several at once, since builds queue for want of a free machine rather
    than a faster one, 4 GiB per vCPU, since ninja compiles nproc + 2 sanitizer translation units at once, three types
    fastest first, which spot takes in this order where it has capacity, since it has one of them almost always and
    seldom a single one. They have no count of their own: the account's spot vCPU quota limits them, and a VM it
    cannot hold does not start, so its job waits for a box.
  EOT
  type = map(object({
    labels         = list(string)
    instance_types = list(string)
  }))
  default = {
    x64 = {
      labels         = ["linux-amd64", "build"]
      instance_types = ["m8a.8xlarge", "m7a.8xlarge", "m6a.8xlarge"]
    }
    arm64 = {
      labels         = ["linux-arm64", "build"]
      instance_types = ["m8g.8xlarge", "m7g.8xlarge", "m6g.8xlarge"]
    }
  }
}

variable "build_runner_idle_minutes" {
  description = "A build VM stays this long after a build for the next one, which then finds the build image and the compiler cache of the last one on it."
  type        = number
  default     = 10
}

variable "build_runner_disk_gb" {
  type    = number
  default = 300
}

variable "build_box_wait_seconds" {
  description = "How long a queued build job may take to reach a free build box, which GitHub gives it within seconds, before an AWS build VM starts for it."
  type        = number
  default     = 15
}

variable "bench_runners_maximum_count" {
  description = "Benchmark VMs of one machine type of scripts/ci/bench_machines.json that may run at once."
  type        = number
  default     = 2
}

variable "bench_runner_boot_minutes" {
  description = "How long a benchmark VM may take to register before it counts as an orphan: a metal one takes minutes to boot."
  type        = number
  default     = 15
}

variable "lambda_dir" {
  description = "Directory of the module's Lambda packages, which fetch-lambdas.sh downloads."
  type        = string
  default     = "lambdas"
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
