output "budget_name" {
  description = "Name of the monthly cost budget."
  value       = aws_budgets_budget.monthly.name
}

output "alert_topic_arn" {
  description = "SNS topic ARN receiving budget alerts."
  value       = aws_sns_topic.budget_alerts.arn
}

output "stop_ec2_action_id" {
  description = "ID of the Budgets Action that stops EC2 instances at 100% spend."
  value       = aws_budgets_budget_action.stop_ec2.id
}
