package sidertest

import (
	"net"
	"testing"
)

func TestStartStopRestart(t *testing.T) {
	s := Start(t)
	if c, err := net.Dial("tcp", s.Addr); err != nil {
		t.Fatal(err)
	} else {
		_ = c.Close()
	}
	s.Stop()
	if c, err := net.Dial("tcp", s.Addr); err == nil {
		_ = c.Close()
		t.Fatal("still listening after Stop")
	}
	s.Restart()
	if c, err := net.Dial("tcp", s.Addr); err != nil {
		t.Fatal(err)
	} else {
		_ = c.Close()
	}
}
