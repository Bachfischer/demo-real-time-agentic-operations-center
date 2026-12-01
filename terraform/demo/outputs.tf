# Everything the presenter needs after the apply, as one block: print it with
# `terraform output -raw demo`.
output "demo" {
  description = "The demo environment's name, ID and Console URL, the cluster ID, the patch agent's endpoint, and the presenter's deploy command"
  value = join("", [
    format("Environment:   %s (%s)\n", module.demo.environment_name, module.demo.environment_id),
    format("Console:       https://confluent.cloud/environments/%s\n", module.demo.environment_id),
    format("Cluster:       %s\n", module.demo.cluster_id),
    format("Patch agent:   %s (lab 6.2's patch_agent_connection points here)\n", var.patch_agent_url),
    format("Presenter:     %s (EnvironmentAdmin)\n", var.presenter_email),
    format("\nThe presenter runs:\n  uv run deploy --environment %s\n", module.demo.environment_name),
  ])
}
