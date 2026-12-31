local workflows_template = import 'tools/github_workflows/workflows_template.libsonnet';

local workflows = workflows_template.getWorkflows(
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
);

// BAZELRC also reaches the Bazel commands started by tools/reformat.sh.
std.mapWithKey(function(_, workflow) workflow + {
  env+: {
    BAZELRC: '${{ github.workspace }}/tools/bazelrc/ci.bazelrc',
  },
}, workflows)
