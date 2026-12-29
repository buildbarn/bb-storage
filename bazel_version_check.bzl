"""Rule for checking that Bazel matches the version pinned by this module."""

def _bazel_version_check_impl(ctx):
    output = ctx.actions.declare_file(ctx.label.name + ".validated")
    ctx.actions.run_shell(
        inputs = [ctx.file._version_file],
        outputs = [output],
        arguments = [ctx.file._version_file.path, ctx.attr.version, output.path],
        command = """
expected="$(cat \"$1\")"
actual="$2"
if test \"$expected\" != \"$actual\"; then
  echo \"Bazel version mismatch: bb-storage pins $expected, running Bazel is $actual\" >&2
  exit 1
fi
printf 'Bazel version validated: %s\\n' \"$actual\" > \"$3\"
""",
        mnemonic = "ValidateBazelVersion",
        progress_message = "Validating Bazel version against bb-storage's .bazelversion",
    )
    return OutputGroupInfo(_validation = depset([output]))

bazel_version_check = rule(
    implementation = _bazel_version_check_impl,
    attrs = {
        "version": attr.string(mandatory = True),
        "_version_file": attr.label(
            allow_single_file = True,
            default = Label("//:.bazelversion"),
        ),
    },
)
