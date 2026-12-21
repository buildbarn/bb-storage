package mirrored

import (
	"sync/atomic"
)

type Backend int

const (
	BackendA Backend = iota
	BackendB
)

type ReadBalancingStrategy interface {
	ChooseBackend() Backend
}

type weightedReadBalancingStrategy struct {
	backendAWeight uint64
	backendBWeight uint64
	round          atomic.Uint64
}

func NewWeightedReadBalancingStrategy(backendAWeight, backendBWeight uint32) ReadBalancingStrategy {
	return &weightedReadBalancingStrategy{
		backendAWeight: uint64(backendAWeight),
		backendBWeight: uint64(backendBWeight),
	}
}

func (s *weightedReadBalancingStrategy) ChooseBackend() Backend {
	if (s.round.Add(1)-1)%(s.backendAWeight+s.backendBWeight) < s.backendAWeight {
		return BackendA
	}
	return BackendB
}
