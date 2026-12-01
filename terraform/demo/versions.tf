# The same pins as the per-developer root (../per-developer/versions.tf), minus random: the
# demo's environment is named as given, with no random suffix.
terraform {
  required_version = ">= 1.3.0"

  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "= 2.94.0"
    }
    http = {
      source  = "hashicorp/http"
      version = "= 3.6.3"
    }
    time = {
      source  = "hashicorp/time"
      version = "= 0.14.2"
    }
  }
}
