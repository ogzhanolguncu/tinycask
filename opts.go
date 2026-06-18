package main

type StratKind int

const (
	OSync StratKind = iota
	Interval
	None
)

type Strat struct {
	Kind       StratKind
	IntervalMs int
}

type options struct {
	SyncOption Strat
}

type Option func(*options)

func WithSyncStrat(s Strat) Option {
	return func(opts *options) {
		opts.SyncOption = s
	}
}
