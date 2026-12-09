variable "aws_region" {
  description = "AWS region used for the demo resources."
  type        = string
  default     = "ap-south-1"
}

variable "project_name" {
  description = "Lowercase prefix used for globally unique S3 bucket names and resources."
  type        = string
  default     = "adhi-lakehouse"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,19}$", var.project_name))
    error_message = "project_name must be 3-20 lowercase letters, numbers, or hyphens and start with a letter."
  }
}

variable "glue_version" {
  description = "AWS Glue runtime version."
  type        = string
  default     = "6.0"
}
