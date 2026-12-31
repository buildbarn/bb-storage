# Buildbarn Bazel preset

Edit [buildbarn_preset.bzl](buildbarn_preset.bzl) to change shared flags. Run
`bazel run //tools/bazelrc:preset.update` to regenerate the checked-in RC after
changing flags, the generator dependency, or the Bazel version.
`bazel test //tools/bazelrc:preset.update_test` checks for drift.

Buildbarn repos that build against bb-storage can pin a revision containing the
preset and load it from their own generator target.

```starlark
load("@bazelrc-preset.bzl", "bazelrc_preset")

load("@com_github_buildbarn_bb_storage//tools/bazelrc:buildbarn_preset.bzl", "BUILDBARN_PRESET")

bazelrc_preset(
    name = "preset",
    extra_presets = BUILDBARN_PRESET,
)
```

Add `bazelrc-preset.bzl` 1.10.0 as a dev dependency in the consuming root
module. Keep bb-storage and protobuf visible under the repository names used
in the flags. Generate and import the local RC, then remove the duplicate flag
lines. The generated file is committed in each repo so changes are visible in
review. Update the bb-storage pin and regenerate to pick up shared changes.

The preset matches the protobuf, Windows host compiler, and host-platform
settings in bb-storage, bb-remote-execution, and bb-remote-asset. Review other
repos' existing toolchains and platforms before importing the full preset.
For example, bb-autoscaler selects prebuilt protoc through a separate
toolchain module. Keep workspace status, signing, and CI invocation policy in
the consuming repo.

## Effect on bb-storage with Bazel 9.3.3

The protobuf and Windows options retain their previous values. The host
platform now uses bb-storage's repository-qualified label so consumers can
resolve the same target. Bazel already enables strict action environments
and additive execution-info modifiers at this version.

The upstream preset changes local sandbox and runfiles behavior
(`--nosandbox_default_allow_network`, `--nobuild_runfile_links`) and
disables automatic Python runfiles init files. It also sets repository-rule
environment values and adds a module download mirror. Python runfiles and
repository-rule results can affect Action digests when they change action
inputs. Sandbox network policy affects what can run locally.

Local builds stop uploading results to a remote cache by default. CI
enables uploads, downloads remote outputs on demand, enables local
fallback, requires a current module lockfile, and allows two test
attempts. See [the generated RC](preset.bazelrc) for the exact values and
the logging, coverage, and debug options.

## Cache compatibility

Compare equivalent actions on the same Bazel version, platforms, and
dependency versions. The remote Action digest includes the
Command digest, input-root digest, execution platform properties, and timeout.
Flags can change the digest by changing the tool, argv, environment, declared
paths, or inputs. A cache endpoint or upload-policy change can change observed
hits even when the digest is identical. Buildbarn's `Digest.GetKey` formats
the digest it receives for lookup. [Bazel's remote action construction](https://github.com/bazelbuild/bazel/blob/9.3.3/src/main/java/com/google/devtools/build/lib/remote/RemoteExecutionService.java)

On macOS arm64, before/after `aquery` comparisons matched the action keys
and recorded inputs, outputs, argv, environment, and execution metadata for
`//pkg/random:random`, `//pkg/digest:digest`, and
`//pkg/proto/configuration/jmespath:jmespath_proto`. In a fresh output base
using the new RC, all three Protoc actions for the last target hit the
disk cache populated with the old RC and reported identical Action digests.
