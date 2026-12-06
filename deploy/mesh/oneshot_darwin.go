//go:build darwin

package main

import "syscall"

const tcpConnectionTimeout = 0x20 // TCP_CONNECTIONTIMEOUT

// oneShot gives a connect a single SYN: the kernel answers within a second whether the route is there, and the
// caller takes its alternate route instead of waiting on retransmissions.
func oneShot(network, address string, raw syscall.RawConn) error {
	var err error
	if controlErr := raw.Control(func(fd uintptr) {
		err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpConnectionTimeout, 1)
	}); controlErr != nil {
		return controlErr
	}
	return err
}
