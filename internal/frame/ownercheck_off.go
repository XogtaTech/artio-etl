//go:build !artio_ownercheck

package frame

const ownerCheck = false

func registerFrozen(*Frame) {}

func verifyFrozen() error { return nil }
