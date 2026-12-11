local workflows_template = import 'tools/github_workflows/workflows_template.libsonnet';

workflows_template.getWorkflows(
  [
    'bb_copy',
    'bb_storage',
    'partition_ephemeral_disks',
    'sync_jwks_to_configmap',
  ],
  [
    'bb_copy:bb_copy',
    'bb_storage:bb_storage',
    'partition_ephemeral_disks:partition_ephemeral_disks',
    'sync_jwks_to_configmap:sync_jwks_to_configmap',
  ],
  lintSteps=[
    {
      name: 'Golangci-lint (rules_lint)',
      run: 'bazel build --config=lint --@rules_lint//lint:fail_on_violation --keep_going //...',
    },
  ],
)
