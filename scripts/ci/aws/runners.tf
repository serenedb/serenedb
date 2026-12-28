data "aws_iam_policy_document" "trust" {
  for_each = toset(["ec2", "lambda"])

  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["${each.key}.amazonaws.com"]
    }
  }
}

resource "aws_cloudwatch_log_group" "logs" {
  for_each          = toset(["/aws/lambda/${var.name}-runners", "/${var.name}/vms"])
  name              = each.key
  retention_in_days = 14
}

resource "aws_security_group" "vm" {
  name        = "${var.name}-vm"
  description = "The CI VMs: outbound only"
  vpc_id      = aws_vpc.ci.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

data "aws_iam_policy_document" "vm" {
  statement {
    actions   = ["ssm:GetParameter", "ssm:DeleteParameter"]
    resources = ["arn:aws:ssm:${var.region}:${var.account_id}:parameter/${var.name}/runners/*"]

    condition {
      test     = "StringLike"
      variable = "ec2:SourceInstanceARN"
      values   = ["*/&{aws:ResourceTag/InstanceId}"]
    }
  }

  statement {
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams"]
    resources = ["${aws_cloudwatch_log_group.logs["/${var.name}/vms"].arn}:*"]
  }
}

resource "aws_iam_role" "vm" {
  name               = "${var.name}-vm"
  assume_role_policy = data.aws_iam_policy_document.trust["ec2"].json
}

resource "aws_iam_role_policy" "vm" {
  name   = "vm"
  role   = aws_iam_role.vm.name
  policy = data.aws_iam_policy_document.vm.json
}

resource "aws_iam_role_policy_attachment" "vm_store" {
  role       = aws_iam_role.vm.name
  policy_arn = aws_iam_policy.store_access.arn
}

resource "aws_iam_instance_profile" "vm" {
  name = aws_iam_role.vm.name
  role = aws_iam_role.vm.name
}

resource "aws_launch_template" "vm" {
  for_each = { x64 = "amd64", arm64 = "arm64" }

  name                                 = "${var.name}-${each.key}"
  update_default_version               = true
  image_id                             = "resolve:ssm:/aws/service/canonical/ubuntu/server/24.04/stable/current/${each.value}/hvm/ebs-gp3/ami-id"
  user_data                            = base64encode(replace(file("${path.module}/vm.sh"), "@NAME@", var.name))
  instance_initiated_shutdown_behavior = "terminate"

  iam_instance_profile {
    arn = aws_iam_instance_profile.vm.arn
  }

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }

  network_interfaces {
    associate_public_ip_address = true
    delete_on_termination       = true
    security_groups             = [aws_security_group.vm.id]
  }
}

resource "aws_sqs_queue" "wake" {
  name                        = "${var.name}-wake.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  visibility_timeout_seconds  = aws_lambda_function.runners.timeout
  message_retention_seconds   = 300
  sqs_managed_sse_enabled     = true
}

resource "aws_cloudwatch_event_rule" "wake" {
  for_each = {
    minute  = { schedule = "rate(1 minute)", pattern = null }
    vm-gone = { schedule = null, pattern = { source = ["aws.ec2"], detail-type = ["EC2 Instance State-change Notification"], detail = { state = ["terminated"] } } }
  }

  name                = "${var.name}-${each.key}"
  schedule_expression = each.value.schedule
  event_pattern       = each.value.pattern == null ? null : jsonencode(each.value.pattern)
}

resource "aws_cloudwatch_event_target" "wake" {
  for_each = toset(["minute", "vm-gone"])
  rule     = aws_cloudwatch_event_rule.wake[each.key].name
  arn      = aws_sqs_queue.wake.arn

  sqs_target {
    message_group_id = "pass"
  }
}

data "aws_iam_policy_document" "wake" {
  statement {
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.wake.arn]

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_cloudwatch_event_rule.wake["minute"].arn, aws_cloudwatch_event_rule.wake["vm-gone"].arn]
    }
  }
}

resource "aws_sqs_queue_policy" "wake" {
  queue_url = aws_sqs_queue.wake.url
  policy    = data.aws_iam_policy_document.wake.json
}

data "aws_iam_policy_document" "runners" {
  statement {
    actions   = ["ec2:DescribeInstances", "ec2:CreateFleet", "ec2:RunInstances", "ec2:CreateTags"]
    resources = ["*"]
  }

  statement {
    actions   = ["ec2:TerminateInstances"]
    resources = ["*"]

    condition {
      test     = "Null"
      variable = "aws:ResourceTag/ci-vm"
      values   = ["false"]
    }
  }

  statement {
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.vm.arn]
  }

  statement {
    actions = ["ssm:GetParameter", "ssm:GetParameters"]
    resources = [
      "arn:aws:ssm:${var.region}:${var.account_id}:parameter${var.github_app_ssm_prefix}/*",
      "arn:aws:ssm:${var.region}::parameter/aws/service/canonical/ubuntu/server/24.04/*",
    ]
  }

  statement {
    actions   = ["ssm:PutParameter", "ssm:AddTagsToResource"]
    resources = ["arn:aws:ssm:${var.region}:${var.account_id}:parameter/${var.name}/runners/*"]
  }

  statement {
    actions   = ["sqs:SendMessage", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
    resources = ["arn:aws:sqs:${var.region}:${var.account_id}:${var.name}-wake.fifo"]
  }

  statement {
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.logs["/aws/lambda/${var.name}-runners"].arn}:*"]
  }
}

resource "aws_iam_role" "runners" {
  name               = "${var.name}-runners"
  assume_role_policy = data.aws_iam_policy_document.trust["lambda"].json
}

resource "aws_iam_role_policy" "runners" {
  name   = "runners"
  role   = aws_iam_role.runners.name
  policy = data.aws_iam_policy_document.runners.json
}

resource "aws_lambda_function" "runners" {
  function_name    = "${var.name}-runners"
  description      = "Picks a machine for every waiting CI job"
  role             = aws_iam_role.runners.arn
  runtime          = "python3.14"
  architectures    = ["arm64"]
  handler          = "runners.handler"
  filename         = "${path.module}/build/runners.zip"
  source_code_hash = filebase64sha256("${path.module}/build/runners.zip")
  memory_size      = 1024
  timeout          = 180

  environment {
    variables = {
      NAME       = var.name
      SUBNETS    = join(",", aws_subnet.public[*].id)
      QUEUE_URL  = "https://sqs.${var.region}.amazonaws.com/${var.account_id}/${var.name}-wake.fifo"
      APP_PREFIX = var.github_app_ssm_prefix
    }
  }

  depends_on = [aws_cloudwatch_log_group.logs, aws_iam_role_policy.runners]
}

resource "aws_lambda_event_source_mapping" "wake" {
  event_source_arn = aws_sqs_queue.wake.arn
  function_name    = aws_lambda_function.runners.arn
  batch_size       = 10
}

resource "aws_lambda_function_url" "github" {
  function_name      = aws_lambda_function.runners.function_name
  authorization_type = "NONE"
}

resource "aws_lambda_permission" "github_url" {
  statement_id           = "github-url"
  function_name          = aws_lambda_function.runners.function_name
  action                 = "lambda:InvokeFunctionUrl"
  principal              = "*"
  function_url_auth_type = "NONE"
}

resource "aws_lambda_permission" "github_invoke" {
  statement_id             = "github-invoke"
  function_name            = aws_lambda_function.runners.function_name
  action                   = "lambda:InvokeFunction"
  principal                = "*"
  invoked_via_function_url = true
}

resource "aws_lambda_invocation" "point_the_app_here" {
  function_name = aws_lambda_function.runners.function_name
  input         = jsonencode({ hook = aws_lambda_function_url.github.function_url })
  depends_on    = [aws_lambda_permission.github_url, aws_lambda_permission.github_invoke]
}
