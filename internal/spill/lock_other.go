//go:build !unix

package spill

import "os"

// No file lock here that ends with its process: directories carry none, and
// nothing is swept.
func canLock(string) bool               { return false }
func ownedByUs(string) bool             { return false }
func holdLock(string) (*os.File, error) { return nil, nil }
func takeLock(string) (*os.File, bool)  { return nil, false }
