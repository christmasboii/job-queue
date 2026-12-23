package main

import (
	"fmt"
	"net"
	"syscall"
	"unsafe"
)

// arpreq is the kernel's struct arpreq.
type arpreq struct {
	addr, hw syscall.RawSockaddr
	flags    int32
	netmask  syscall.RawSockaddr
	dev      [16]byte
}

const (
	arpComplete  = 0x02
	arpPermanent = 0x04
)

// setCut makes every packet this container sends to ip vanish, or stops doing
// so. It pins ip to a hardware address that nobody has, so packets leave and no
// one picks them up: nothing is reset, and connecting hangs instead of failing,
// as behind a dead link. It needs no firewall tools and no kernel modules.
func setCut(ip string, cut bool) error {
	ip4 := net.ParseIP(ip).To4()
	if ip4 == nil {
		return fmt.Errorf("%q is not an IPv4 address", ip)
	}
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_DGRAM, 0)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	req := arpreq{flags: arpComplete | arpPermanent}
	req.addr.Family = syscall.AF_INET
	for i, b := range ip4 {
		req.addr.Data[2+i] = int8(b) // after the port
	}
	req.hw.Family = syscall.ARPHRD_ETHER
	copy(req.dev[:], "eth0")
	op := uintptr(syscall.SIOCDARP)
	if cut {
		op = syscall.SIOCSARP
		req.hw.Data[0], req.hw.Data[5] = 0x02, 0x01 // locally administered, unused
	}
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), op, uintptr(unsafe.Pointer(&req))); errno != 0 {
		return fmt.Errorf("change neighbour %s: %w", ip, errno)
	}
	return nil
}
