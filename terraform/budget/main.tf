# Phase 0 cost guardrail.
#
# Two independent layers:
#   1. A notification-only alarm at alert_threshold_percent (SNS email).
#   2. A NATIVE Budgets Action that stops EC2 instances when actual spend hits
#      100% of the monthly limit - no custom shutoff Lambda. Approval is
#      AUTOMATIC so the guardrail works with zero human in the loop.
#
# Everything is scoped to resources tagged Project = var.name_prefix so the
# budget only watches Zeitgeist spend, not the whole account.

locals {
  budget_name = "${var.name_prefix}-monthly"
  project_tag = var.name_prefix
}

# --- SNS: where budget alerts land -------------------------------------------

resource "aws_sns_topic" "budget_alerts" {
  name = "${var.name_prefix}-budget-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.budget_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# --- IAM role Budgets assumes to actually stop instances ---------------------

data "aws_iam_policy_document" "budget_assume_role" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["budgets.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "budget_stop_ec2" {
  statement {
    sid = "RunStopEC2Document"
    actions = [
      "ssm:StartAutomationExecution",
      "ec2:DescribeInstances",
      "ec2:StopInstances",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role" "budget_action" {
  name               = "${var.name_prefix}-budget-action"
  assume_role_policy = data.aws_iam_policy_document.budget_assume_role.json
}

resource "aws_iam_role_policy" "budget_action" {
  name   = "${var.name_prefix}-budget-action"
  role   = aws_iam_role.budget_action.id
  policy = data.aws_iam_policy_document.budget_stop_ec2.json
}

# --- The budget itself --------------------------------------------------------

resource "aws_budgets_budget" "monthly" {
  name         = local.budget_name
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  # Only watch spend tagged to this project.
  cost_filter {
    name   = "TagKey"
    values = [local.project_tag]
  }

  # Notification at the soft threshold (both forecast and actual).
  notification {
    comparison_operator       = "GREATER_THAN"
    threshold                 = var.alert_threshold_percent
    threshold_type            = "PERCENTAGE"
    notification_type         = "ACTUAL"
    subscriber_sns_topic_arns = [aws_sns_topic.budget_alerts.arn]
  }

  notification {
    comparison_operator       = "GREATER_THAN"
    threshold                 = var.alert_threshold_percent
    threshold_type            = "PERCENTAGE"
    notification_type         = "FORECASTED"
    subscriber_sns_topic_arns = [aws_sns_topic.budget_alerts.arn]
  }
}

# --- The guardrail: stop EC2 instances at 100% actual ------------------------
#
# AWS models the native "stop EC2 instances" budget action as
# action_type = RUN_SSM_DOCUMENTS with an ssm_action_definition whose
# action_sub_type = STOP_EC2_INSTANCES (it runs the AWS-StopEC2Instance
# automation document). Approval is AUTOMATIC so the shutoff happens with zero
# human in the loop; SNS still gets notified.

resource "aws_budgets_budget_action" "stop_ec2" {
  budget_name        = aws_budgets_budget.monthly.name
  action_type        = "RUN_SSM_DOCUMENTS"
  approval_model     = "AUTOMATIC"
  execution_role_arn = aws_iam_role.budget_action.arn

  action_threshold {
    action_threshold_type  = "PERCENTAGE"
    action_threshold_value = 100
  }

  notification_type = "ACTUAL"

  definition {
    ssm_action_definition {
      action_sub_type = "STOP_EC2_INSTANCES"
      region          = var.region
      instance_ids    = var.guardrail_instance_ids
    }
  }

  subscriber {
    address           = aws_sns_topic.budget_alerts.arn
    subscription_type = "SNS"
  }
}
