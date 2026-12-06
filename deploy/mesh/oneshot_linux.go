//go:build linux

package main

import "syscall"

const tcpUserTimeout = 0x12 // TCP_USER_TIMEOUT

// oneShot makes the kernel ruthless, so a gone route is found by the send that needs it. A connect gets the fewest
// SYN retransmissions Linux allows (one); bytes that go unacknowledged for a second end the connection.
func oneShot(network, address string, raw syscall.RawConn) error {
	var err error
	if controlErr := raw.Control(func(fd uintptr) {
		err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_SYNCNT, 1)
		if err == nil {
			err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, 1000)
		}
	}); controlErr != nil {
		return controlErr
	}
	return err
}
