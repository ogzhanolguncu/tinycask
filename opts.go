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

// WithSyncStrat sets when writes are flushed to disk: OSync fsyncs every write
// (durable, slowest, the default), Interval fsyncs on a timer (set IntervalMs in
// [1, 60000]), None leaves flushing to the OS until Close. Weaker strategies
// trade durability on crash for throughput.
func WithSyncStrat(s Strat) Option {
	return func(opts *options) {
		opts.SyncOption = s
	}
}

// WithThresholdOf sets the active segment's max size in bytes before a write
// rolls over to a new segment. Range [headerSize, 256 MiB], default 128 MiB. A
// single record larger than the threshold still gets its own segment.
func WithThresholdOf(t uint64) Option {
	return func(opts *options) {
		opts.Threshold = t
	}
}

// WithAutoMerge toggles the background compaction loop. Off by default; when on,
// the loop periodically checks the immutable segments and compacts them once
// WithMergeThreshold and WithMinSegments are both satisfied.
func WithAutoMerge(enabled bool) Option {
	return func(opts *options) {
		opts.AutoMergeEnabled = enabled
	}
}

// WithMergeThreshold sets the dead-byte fraction (dead / total bytes across all
// immutable segments) that makes auto-merge eligible. Range (0.0, 1.0], default
// 0.30. Only consulted when auto-merge is enabled.
func WithMergeThreshold(f float64) Option {
	return func(opts *options) {
		opts.AutoMergeThreshold = f
	}
}

// WithMinSegments sets how many immutable segments must exist before auto-merge
// runs, so tiny stores don't churn. Minimum and default 2. Only consulted when
// auto-merge is enabled.
func WithMinSegments(n int) Option {
	return func(opts *options) {
		opts.AutoMergeMinSegments = n
	}
}

// WithMergeCheckInterval sets how often, in milliseconds, the auto-merge loop
// checks eligibility. Range [1, 60000], default 5 minutes. Only consulted when
// auto-merge is enabled.
func WithMergeCheckInterval(ms int) Option {
	return func(opts *options) {
		opts.AutoMergeInterval = ms
	}
}

type options struct {
	SyncOption Strat
	Threshold  uint64

	AutoMergeEnabled     bool
	AutoMergeThreshold   float64
	AutoMergeMinSegments int
	AutoMergeInterval    int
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

	minMergeThreshold     = 0.0
	maxMergeThreshold     = 1.0
	defaultMergeThreshold = 0.30

	minMinSegments     = 2
	defaultMinSegments = 2

	minMergeCheckMs     = 1
	maxMergeCheckMs     = 60_000
	defaultMergeCheckMs = 5 * 60 * 1000
)

func newOptions(opts ...Option) (options, error) {
	o := options{
		SyncOption: Strat{Kind: OSync},
		Threshold:  defaultThreshold,

		AutoMergeEnabled:     false,
		AutoMergeThreshold:   defaultMergeThreshold,
		AutoMergeMinSegments: defaultMinSegments,
		AutoMergeInterval:    defaultMergeCheckMs,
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
	if o.Threshold < minThreshold {
		return fmt.Errorf("threshold %d below minimum %d", o.Threshold, minThreshold)
	}
	if o.Threshold > maxThreshold {
		return fmt.Errorf("threshold %d exceeds maximum %d", o.Threshold, maxThreshold)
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

	if o.AutoMergeEnabled {
		if o.AutoMergeThreshold <= minMergeThreshold || o.AutoMergeThreshold > maxMergeThreshold {
			return fmt.Errorf("merge threshold %.3f out of range (%.1f, %.1f]",
				o.AutoMergeThreshold, minMergeThreshold, maxMergeThreshold)
		}
		if o.AutoMergeMinSegments < minMinSegments {
			return fmt.Errorf("min segments %d below minimum %d", o.AutoMergeMinSegments, minMinSegments)
		}
		if o.AutoMergeInterval != 0 {
			if o.AutoMergeInterval < minMergeCheckMs || o.AutoMergeInterval > maxMergeCheckMs {
				return fmt.Errorf("merge check interval %dms out of range [%d, %d]",
					o.AutoMergeInterval, minMergeCheckMs, maxMergeCheckMs)
			}
		}
	}

	return nil
}
