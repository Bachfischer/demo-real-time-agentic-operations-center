# Not a module: the modules/ folder's own configuration, which creates nothing, so that
# `terraform test` can run the module tests (tests/) from here, against the same provider pins
# as the three roots (../per-developer, ../shared-env, ../demo). Each test's run block loads
# ./developer or ./workshop_stack.
terraform {
  required_version = ">= 1.7.0"

  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "= 2.94.0"
    }
    time = {
      source  = "hashicorp/time"
      version = "= 0.14.2"
    }
  }
}
