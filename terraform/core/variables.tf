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

variable "ingest_package_path" {
  description = <<-EOT
    Local path to the built Lambda deployment package (zeitgeist ingest).
    The package is assembled in CI - `terraform validate` does not need it
    to exist, but `plan`/`apply` do.
  EOT
  type        = string
  default     = "build/zeitgeist-ingest.zip"
}

variable "gdelt_schedule_minutes" {
  description = "How often the GDELT ingest Lambda fires (matches the GDELT 15-min batch grid)."
  type        = number
  default     = 15
}

variable "rss_schedule_minutes" {
  description = "How often the RSS ingest Lambda fires."
  type        = number
  default     = 15
}
