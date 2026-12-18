locals {
  github_app_ssm = {
    for key in ["id", "key_base64", "webhook_secret"] : key => {
      name = "${var.github_app_ssm_prefix}/${key}"
      arn  = "arn:aws:ssm:${var.region}:${var.account_id}:parameter${var.github_app_ssm_prefix}/${key}"
    }
  }
}

module "runners" {
  source  = "github-aws-runners/github-runner/aws"
  version = "8.1.2"

  prefix     = var.name
  aws_region = var.region
  vpc_id     = aws_vpc.ci.id
  subnet_ids = aws_subnet.public[*].id

  github_app = {
    id_ssm             = local.github_app_ssm["id"]
    key_base64_ssm     = local.github_app_ssm["key_base64"]
    webhook_secret_ssm = local.github_app_ssm["webhook_secret"]
  }

  webhook_lambda_zip                = "${path.module}/${var.lambda_dir}/webhook.zip"
  runners_lambda_zip                = "${path.module}/${var.lambda_dir}/runners.zip"
  runner_binaries_syncer_lambda_zip = "${path.module}/${var.lambda_dir}/runner-binaries-syncer.zip"

  enable_organization_runners = true
  runner_group_name           = var.runner_group_name
  runner_extra_labels         = var.runner_labels
  runner_name_prefix          = "aws-"

  instance_types                              = var.runner_instance_types
  instance_target_capacity_type               = "spot"
  instance_allocation_strategy                = "price-capacity-optimized"
  enable_runner_on_demand_failover_for_errors = ["InsufficientInstanceCapacity"]
  create_service_linked_role_spot             = true
  runners_maximum_count                       = var.runners_maximum_count

  scale_up_reserved_concurrent_executions = -1

  enable_ephemeral_runners        = false
  minimum_running_time_in_minutes = var.runner_idle_minutes
  scale_down_schedule_expression  = "cron(* * * * ? *)"

  associate_public_ipv4_address = true
  block_device_mappings = [{
    volume_size = var.runner_disk_gb
    volume_type = "gp3"
    iops        = 6000
    throughput  = 250
  }]

  runner_iam_role_managed_policy_arns = [aws_iam_policy.store_access.arn]

  userdata_pre_install = <<-EOT
    dnf install -y git python3.11
    ln -sf /usr/bin/python3.11 /usr/local/bin/python3
    install -d -o ec2-user -g ec2-user /mnt/data/sdb-ci
  EOT

  logging_retention_in_days = 14
}
