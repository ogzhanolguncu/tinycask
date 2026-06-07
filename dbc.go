package main

import "fmt"

// Enabled lets you compile contracts out in production builds.
var Enabled = true

func require(cond bool, msg string, args ...any) {
	check(cond, "precondition", msg, args...)
}

func ensure(cond bool, msg string, args ...any) {
	check(cond, "postcondition", msg, args...)
}

func invariant(cond bool, msg string, args ...any) {
	check(cond, "invariant", msg, args...)
}

func assert(cond bool, msg string, args ...any) {
	check(cond, "assertion", msg, args...)
}

func check(cond bool, kind, msg string, args ...any) {
	if Enabled && !cond {
		panic(fmt.Sprintf("%s violated: %s", kind, fmt.Sprintf(msg, args...)))
	}
}
