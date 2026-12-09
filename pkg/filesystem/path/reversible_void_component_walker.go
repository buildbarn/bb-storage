package path

type reversibleVoidComponentWalker struct{}

func (reversibleVoidComponentWalker) OnDirectory(name Component) (GotDirectoryOrSymlink, error) {
	return GotDirectory{
		Child:        ReversibleVoidComponentWalker,
		IsReversible: true,
	}, nil
}

func (reversibleVoidComponentWalker) OnTerminal(name Component) (*GotSymlink, error) {
	return nil, nil
}

func (reversibleVoidComponentWalker) OnUp() (ComponentWalker, error) {
	return ReversibleVoidComponentWalker, nil
}

// ReversibleVoidComponentWalker is identical to VoidComponentWalker,
// except that it reports all directories as being reversible. When used
// in combination with Builder, it can be used to construct paths whose
// components are known to be directories, as opposed to symbolic links.
// This permits ".." components that follow them to be removed.
var ReversibleVoidComponentWalker ComponentWalker = reversibleVoidComponentWalker{}
