resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_policy_document" "github_store_trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringLike"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:${var.github_repository}:*"]
    }
  }
}

resource "aws_iam_role" "github_store" {
  name                 = "${var.name}-github-store"
  assume_role_policy   = data.aws_iam_policy_document.github_store_trust.json
  max_session_duration = 43200
}

resource "aws_iam_role_policy_attachment" "github_store" {
  role       = aws_iam_role.github_store.name
  policy_arn = aws_iam_policy.store_access.arn
}

data "aws_iam_policy_document" "prices" {
  statement {
    actions   = ["pricing:GetProducts", "ec2:DescribeSpotPriceHistory", "cloudwatch:GetMetricStatistics"]
    resources = ["*"]
  }
}

resource "aws_iam_policy" "prices" {
  name   = "${var.name}-prices"
  policy = data.aws_iam_policy_document.prices.json
}

resource "aws_iam_role_policy_attachment" "github_prices" {
  role       = aws_iam_role.github_store.name
  policy_arn = aws_iam_policy.prices.arn
}
