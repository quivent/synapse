//go:build darwin

package main

import "syscall"

const (
	tcpConnectionTimeout = 0x20 // TCP_CONNECTIONTIMEOUT
	tcpRxtConnDropTime   = 0x80 // TCP_RXT_CONNDROPTIME
)

// oneShot makes the kernel ruthless, so a gone route is found by the send that needs it. A connect is a single SYN
// answered within a second; bytes that go unacknowledged for a second end the connection.
func oneShot(network, address string, raw syscall.RawConn) error {
	var err error
	if controlErr := raw.Control(func(fd uintptr) {
		err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpConnectionTimeout, 1)
		if err == nil {
			err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpRxtConnDropTime, 1)
		}
	}); controlErr != nil {
		return controlErr
	}
	return err
}
