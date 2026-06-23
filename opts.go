package main

import (
	"fmt"
)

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

func WithSyncStrat(s Strat) Option {
	return func(opts *options) {
		opts.SyncOption = s
	}
}

func WithThresholdOf(t uint64) Option {
	return func(opts *options) {
		opts.ThresholdOption = t
	}
}

type options struct {
	SyncOption      Strat
	ThresholdOption uint64
}

type Option func(*options)

const (
	maxKeySize   uint64 = 64 << 10 // 64 KiB
	maxValueSize uint64 = 1 << 20  // 1 MiB
	headerSize   uint64 = offKey   // CRC+epoch+type+keysize+valsize

	// floor must hold at least the header of one record. Kept tiny so demos can
	// force rotation with small, human-readable values (a max-size record simply
	// always rotates onto its own segment, which is fine).
	minThreshold     uint64 = headerSize
	maxThreshold     uint64 = 256 << 20 // 256 MiB ceiling
	defaultThreshold uint64 = 128 << 20

	minIntervalMs = 1
	maxIntervalMs = 60_000
)

func newOptions(opts ...Option) (options, error) {
	o := options{
		SyncOption:      Strat{Kind: OSync},
		ThresholdOption: defaultThreshold,
	}
	for _, fn := range opts {
		fn(&o)
	}
	if err := o.validate(); err != nil {
		return options{}, err
	}
	return o, nil
}

func (o options) validate() error {
	if o.ThresholdOption < minThreshold {
		return fmt.Errorf("threshold %d below minimum %d", o.ThresholdOption, minThreshold)
	}
	if o.ThresholdOption > maxThreshold {
		return fmt.Errorf("threshold %d exceeds maximum %d", o.ThresholdOption, maxThreshold)
	}

	switch o.SyncOption.Kind {
	case OSync, None:
		// no interval needed
	case Interval:
		if o.SyncOption.IntervalMs < minIntervalMs || o.SyncOption.IntervalMs > maxIntervalMs {
			return fmt.Errorf("sync interval %dms out of range [%d, %d]",
				o.SyncOption.IntervalMs, minIntervalMs, maxIntervalMs)
		}
	default:
		return fmt.Errorf("unknown sync strategy %d", o.SyncOption.Kind)
	}
	return nil
}
