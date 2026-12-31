"""Shared Bazel flags for Buildbarn modules that use bb-storage's build settings."""

BUILDBARN_PRESET = {
    "@protobuf//bazel/toolchains:prefer_prebuilt_protoc": struct(
        default = True,
        description = "Prefer the prebuilt protoc toolchain for protobuf actions.",
    ),
    "define": struct(
        command = "common:windows",
        default = "protobuf_allow_msvc=true",
        description = "Allow building protobuf with MSVC on Windows.",
    ),
    "host_cxxopt": struct(
        command = "common:windows",
        default = "/std:c++17",
        description = "Use C++17 when compiling host tools such as protobuf on Windows.",
    ),
    "host_platform": struct(
        default = "@com_github_buildbarn_bb_storage//tools/platforms:host",
        description = "Use the shared Buildbarn host platform for host tools and tests.",
    ),
    "protocopt": struct(
        default = "--fatal_warnings",
        description = "Treat protoc warnings as errors using the same argument across Buildbarn modules.",
    ),
}
