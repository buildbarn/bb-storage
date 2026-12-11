package tools

import (
	// Used by //:buildifier.
	_ "github.com/bazel-contrib/buildtools/v10/buildifier"
	// Used by CI.
	_ "golang.org/x/lint"
	// Used by CI.
	_ "mvdan.cc/gofumpt"
)
