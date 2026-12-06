//go:build linux

package main

import "syscall"

// oneShot makes the kernel give a connect the fewest SYN retransmissions Linux allows (one), so a dead route fails
// in about three seconds and the caller takes its alternate route instead of waiting on the system default.
func oneShot(network, address string, raw syscall.RawConn) error {
	var err error
	if controlErr := raw.Control(func(fd uintptr) {
		err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_SYNCNT, 1)
	}); controlErr != nil {
		return controlErr
	}
	return err
}
