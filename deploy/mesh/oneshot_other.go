//go:build !linux && !darwin && !windows

package main

import "syscall"

// oneShot leaves connects and retransmission to the kernel's own schedule where no per-socket option exists.
func oneShot(network, address string, raw syscall.RawConn) error { return nil }
