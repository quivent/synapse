//go:build windows

package main

import "syscall"

const tcpMaxRT = 5 // TCP_MAXRT

// oneShot makes the kernel ruthless, so a gone route is found by the send that needs it: a connect or unacknowledged
// bytes get one second of retransmission.
func oneShot(network, address string, raw syscall.RawConn) error {
	var err error
	if controlErr := raw.Control(func(fd uintptr) {
		err = syscall.SetsockoptInt(syscall.Handle(fd), syscall.IPPROTO_TCP, tcpMaxRT, 1)
	}); controlErr != nil {
		return controlErr
	}
	return err
}
