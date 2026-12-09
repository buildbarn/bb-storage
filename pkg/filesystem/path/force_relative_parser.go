package path

type forceRelativeParser struct {
	base Parser
}

// NewForceRelativeParser creates a Parser that parses paths as if they
// were relative. The leading slash of absolute paths, drive letters and
// UNC shares are ignored, causing resolution to continue in the
// current directory of the ScopeWalker.
//
// This can be used in combination with Builder to place an absolute
// path underneath another directory (e.g., when emulating a chroot).
// Note that ".." components applied against that directory are not
// discarded.
func NewForceRelativeParser(base Parser) Parser {
	return forceRelativeParser{
		base: base,
	}
}

func (p forceRelativeParser) ParseScope(scopeWalker ScopeWalker) (next ComponentWalker, remainder RelativeParser, err error) {
	return p.base.ParseScope(forceRelativeScopeWalker{base: scopeWalker})
}

// forceRelativeScopeWalker is used by forceRelativeParser to convert
// any scope reported by the underlying Parser to a relative one.
type forceRelativeScopeWalker struct {
	base ScopeWalker
}

func (sw forceRelativeScopeWalker) OnAbsolute() (ComponentWalker, error) {
	return sw.base.OnRelative()
}

func (sw forceRelativeScopeWalker) OnDriveLetter(drive rune) (ComponentWalker, error) {
	return sw.base.OnRelative()
}

func (sw forceRelativeScopeWalker) OnRelative() (ComponentWalker, error) {
	return sw.base.OnRelative()
}

func (sw forceRelativeScopeWalker) OnShare(server, share string) (ComponentWalker, error) {
	return sw.base.OnRelative()
}
