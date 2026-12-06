//go:build !linux && !darwin

package main

import "syscall"

// oneShot leaves the connect to the kernel's own schedule where no per-socket option exists.
func oneShot(network, address string, raw syscall.RawConn) error { return nil }
