variable "name_prefix" {
  description = "Prefix for all resource names."
  type        = string
  default     = "zeitgeist"
}

variable "region" {
  description = "AWS region for all resources."
  type        = string
  default     = "us-east-1"
}

variable "monthly_limit_usd" {
  description = "Monthly spend ceiling that trips the EC2-stop action."
  type        = number
  default     = 10
}

variable "alert_threshold_percent" {
  description = "Percent of budget at which the SNS alert fires (forecast + actual)."
  type        = number
  default     = 80
}

variable "alert_email" {
  description = "Email subscribed to budget alerts. Set via TF_VAR_alert_email; empty means no subscription."
  type        = string
  default     = ""
}

variable "guardrail_instance_ids" {
  description = "EC2 instance IDs the budget action stops at 100% spend (AWS requires explicit IDs for STOP_EC2_INSTANCES)."
  type        = set(string)
  default     = []
}
