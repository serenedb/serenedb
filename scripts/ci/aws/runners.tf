locals {
  github_app_ssm = {
    for key in ["id", "key_base64", "webhook_secret"] : key => {
      name = "${var.github_app_ssm_prefix}/${key}"
      arn  = "arn:aws:ssm:${var.region}:${var.account_id}:parameter${var.github_app_ssm_prefix}/${key}"
    }
  }

  bench_machines = jsondecode(file("${path.module}/../bench_machines.json")).machines

  ami = {
    for arch, name in {
      x64   = "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"
      arm64 = "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-arm64-server-*"
    } : arch => { filter = { name = [name], state = ["available"] }, owners = ["099720109477"] }
  }

  runner = {
    runner_os                            = "linux"
    enable_organization_runners          = true
    runner_group_name                    = var.runner_group_name
    runner_run_as                        = "ubuntu"
    userdata_template                    = "${path.module}/templates/user-data.sh"
    scale_down_schedule_expression       = "cron(* * * * ? *)"
    runner_iam_role_managed_policy_arns  = [aws_iam_policy.store_access.arn]
    instance_target_capacity_type        = "spot"
    instance_allocation_strategy         = "price-capacity-optimized"
    enable_on_demand_failover_for_errors = ["InsufficientInstanceCapacity"]
    runner_log_files = [
      for file in [
        { group = "messages", path = "/var/log/syslog" },
        { group = "user_data", path = "/var/log/user-data.log" },
        { group = "runner", path = "/opt/actions-runner/_diag/Runner_**.log" },
        { group = "runner-startup", path = "/var/log/runner-startup.log" },
        ] : {
        log_group_name   = file.group
        prefix_log_group = true
        file_path        = file.path
        log_stream_name  = "{instance_id}"
      }
    ]
  }
}

moved {
  from = module.runners.module.runner_binaries[0]
  to   = module.runners.module.runner_binaries["linux_x64"]
}

module "runners" {
  source  = "github-aws-runners/github-runner/aws//modules/multi-runner"
  version = "8.1.2"

  prefix     = var.name
  aws_region = var.region
  vpc_id     = aws_vpc.ci.id
  subnet_ids = aws_subnet.public[*].id

  associate_public_ipv4_address = true

  github_app = {
    id_ssm             = local.github_app_ssm["id"]
    key_base64_ssm     = local.github_app_ssm["key_base64"]
    webhook_secret_ssm = local.github_app_ssm["webhook_secret"]
  }

  webhook_lambda_zip                = "${path.module}/${var.lambda_dir}/webhook.zip"
  runners_lambda_zip                = "${path.module}/${var.lambda_dir}/runners.zip"
  runner_binaries_syncer_lambda_zip = "${path.module}/${var.lambda_dir}/runner-binaries-syncer.zip"

  logging_retention_in_days = 14

  multi_runner_config = merge(
    {
      test = {
        matcherConfig = {
          labelMatchers = [var.runner_labels]
          exactMatch    = true
        }
        runner_config = merge(local.runner, {
          runner_architecture                  = "x64"
          ami                                  = local.ami.x64
          runner_extra_labels                  = var.runner_labels
          runner_name_prefix                   = "aws-"
          instance_types                       = var.runner_instance_types
          create_service_linked_role_spot      = true
          runners_maximum_count                = var.runners_maximum_count
          minimum_running_time_in_minutes      = var.runner_idle_minutes
          scale_down_idle_confirmation_seconds = var.runner_idle_minutes * 60
          block_device_mappings = [{
            device_name = "/dev/sda1"
            volume_size = var.runner_disk_gb
            volume_type = "gp3"
            iops        = 6000
            throughput  = 250
          }]
        })
      }
    },
    {
      for arch, pool in var.build_pools : "build-${arch}" => {
        matcherConfig = {
          labelMatchers = [pool.labels]
          exactMatch    = true
        }
        runner_config = merge(local.runner, {
          runner_architecture                  = arch
          ami                                  = local.ami[arch]
          runner_extra_labels                  = pool.labels
          runner_name_prefix                   = "aws-build-"
          instance_types                       = pool.instance_types
          userdata_post_install                = "sysctl -w kernel.randomize_va_space=0"
          instance_allocation_strategy         = "capacity-optimized-prioritized"
          runners_maximum_count                = -1
          minimum_running_time_in_minutes      = var.build_runner_idle_minutes
          scale_down_idle_confirmation_seconds = var.build_runner_idle_minutes * 60
          delay_webhook_event                  = var.build_box_wait_seconds
          enable_job_queued_check              = true
          enable_on_demand_failover_for_errors = []
          block_device_mappings = [{
            device_name = "/dev/sda1"
            volume_size = var.build_runner_disk_gb
            volume_type = "gp3"
            iops        = 6000
            throughput  = 500
          }]
        })
      }
    },
    {
      for type, machine in local.bench_machines : "bench-${replace(type, ".", "-")}" => {
        matcherConfig = {
          labelMatchers = [["bench", type]]
          exactMatch    = true
        }
        runner_config = merge(local.runner, {
          runner_architecture         = machine.arch
          ami                         = local.ami[machine.arch]
          runner_extra_labels         = ["bench", type]
          runner_name_prefix          = "aws-bench-"
          instance_types              = [type]
          enable_ephemeral_runners    = true
          runners_maximum_count       = var.bench_runners_maximum_count
          runner_boot_time_in_minutes = var.bench_runner_boot_minutes
          userdata_post_install       = "mount -o remount,noinit_itable /"

          enable_on_demand_failover_for_errors = ["InsufficientInstanceCapacity", "UnfulfillableCapacity"]
          block_device_mappings = [{
            device_name = "/dev/sda1"
            volume_size = machine.disk_gb
            volume_type = machine.volume_type
            iops        = try(machine.iops, null)
            throughput  = try(machine.throughput, null)
          }]
        })
      }
    },
  )
}
