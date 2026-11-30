# Versions are pinned in the root's versions.tf. modules/workshop_stack declares the time
# provider it uses.
terraform {
  required_providers {
    confluent = {
      source = "confluentinc/confluent"
    }
  }
}
