// Package sidertest starts a real Sider server for integration tests.
//
// It looks for the binary in $SIDER_BIN, then on $PATH as "sider". Tests skip
// when neither exists. Build one with:
//
//	cd "$(go env GOMODCACHE)/github.com/!agnibha!ray/sider/v2@v2.2.0" && \
//	  CGO_ENABLED=0 go build -o /some/dir/sider .
package sidertest

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// Server is a running (or stopped) Sider process on a fixed loopback port.
type Server struct {
	Addr  string // 127.0.0.1:PORT, stable across Restart
	Token string // random per server; never logged

	t       testing.TB
	bin     string
	dir     string
	tokFile string
	mu      sync.Mutex
	cmd     *exec.Cmd
}

// Bin returns the Sider binary path, or "" when none is available.
func Bin() string {
	if p := os.Getenv("SIDER_BIN"); p != "" {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	if p, err := exec.LookPath("sider"); err == nil {
		return p
	}
	return ""
}

// Start launches Sider on a free loopback port with a random token and a
// temporary data directory. It skips the test when no binary is available and
// stops the server at cleanup.
func Start(t testing.TB) *Server {
	t.Helper()
	bin := Bin()
	if bin == "" {
		t.Skip("sider binary not found: set SIDER_BIN to a Sider 2.2.0 server binary")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("sidertest: free port: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	raw := make([]byte, 24)
	_, _ = rand.Read(raw)
	dir := t.TempDir()
	s := &Server{Addr: addr, Token: hex.EncodeToString(raw), t: t, bin: bin, dir: dir,
		tokFile: filepath.Join(dir, "token")}
	if err := os.WriteFile(s.tokFile, []byte(s.Token), 0o600); err != nil {
		t.Fatalf("sidertest: token file: %v", err)
	}
	s.Restart()
	t.Cleanup(s.Stop)
	return s
}

// Stop kills the server (SIGKILL: no graceful shutdown) and waits for it.
// It is idempotent.
func (s *Server) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd == nil {
		return
	}
	_ = s.cmd.Process.Kill()
	_ = s.cmd.Wait()
	s.cmd = nil
}

// Restart starts the server again on the same address and data directory
// (stopping it first if running) and waits until it accepts connections.
func (s *Server) Restart() {
	s.t.Helper()
	s.Stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd := exec.Command(s.bin,
		"--port", s.Addr, "--http-port", "",
		"--data-dir", filepath.Join(s.dir, "tables"), "--wal-file", filepath.Join(s.dir, "sider.wal"),
		"--auth-token-file", s.tokFile, "--sync", "never")
	if testing.Verbose() {
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	}
	if err := cmd.Start(); err != nil {
		s.t.Fatalf("sidertest: start sider: %v", err)
	}
	s.cmd = cmd
	deadline := time.Now().Add(10 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", s.Addr, 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("sidertest: sider did not listen on %s: %v", s.Addr, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// String never includes the token.
func (s *Server) String() string { return fmt.Sprintf("sider@%s", s.Addr) }
