//go:build linux

package manager

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/travislee89/quectel-qmi-go/pkg/qmi"
)

func processHoldsPath(t *testing.T, target string) bool {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if link, _ := os.Readlink(filepath.Join("/proc/self/fd", entry.Name())); link == target {
			return true
		}
	}
	return false
}

// newStoppableManager 返回一个用真实 fd (FIFO) 充当控制口的 Manager。
func newStoppableManager(t *testing.T) (*Manager, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "cdc-wdm0")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	m := New(Config{Device: ModemDevice{ControlPath: path}}, nil)
	m.checkSIMHook = func() error { return nil }
	return m, path
}

func openFakeClient(m *Manager, path string) error {
	client, err := qmi.NewClientWithOptions(context.Background(), path, qmi.ClientOptions{ReadDeadline: 20 * time.Millisecond})
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.client = client
	m.mu.Unlock()
	return nil
}

func assertStoppedClean(t *testing.T, m *Manager, path string, startErr error) {
	t.Helper()
	if !errors.Is(startErr, ErrStoppedDuringStart) {
		t.Fatalf("StartCoreContext() error=%v, want ErrStoppedDuringStart", startErr)
	}
	if m.IsCoreReady() || m.IsControlReady() {
		t.Fatal("manager reports ready after Stop")
	}
	if processHoldsPath(t, path) {
		t.Fatal("control device fd leaked after Stop")
	}
}

func startAsync(m *Manager) <-chan error {
	done := make(chan error, 1)
	go func() { done <- m.StartCoreContext(context.Background()) }()
	return done
}

// 打开操作在 Stop 之后才成功时，client 必须被立即关闭。
func TestStopWhileOpeningReleasesLateClient(t *testing.T) {
	m, path := newStoppableManager(t)
	opening := make(chan struct{})
	m.openClientAndAllocateServicesHook = func(ctx context.Context) error {
		close(opening)
		<-ctx.Done()
		return openFakeClient(m, path)
	}
	started := startAsync(m)
	<-opening
	if err := m.Stop(); err != nil {
		t.Fatal(err)
	}
	if processHoldsPath(t, path) {
		t.Fatal("control device fd still open when Stop returned")
	}
	assertStoppedClean(t, m, path, <-started)
}

func TestStopWhileAllocatingServicesReleasesClient(t *testing.T) {
	m, path := newStoppableManager(t)
	opened := make(chan struct{})
	m.openClientAndAllocateServicesHook = func(ctx context.Context) error {
		if err := openFakeClient(m, path); err != nil {
			return err
		}
		close(opened)
		<-ctx.Done()
		return ctx.Err()
	}
	started := startAsync(m)
	<-opened
	if err := m.Stop(); err != nil {
		t.Fatal(err)
	}
	assertStoppedClean(t, m, path, <-started)
}

func TestStopDuringSIMCheckReleasesClient(t *testing.T) {
	m, path := newStoppableManager(t)
	m.openClientAndAllocateServicesHook = func(context.Context) error { return openFakeClient(m, path) }
	checking, release := make(chan struct{}), make(chan struct{})
	m.checkSIMHook = func() error {
		close(checking)
		<-release
		return nil
	}
	started := startAsync(m)
	<-checking
	stopped := make(chan error, 1)
	go func() { stopped <- m.Stop() }()
	select {
	case <-stopped:
		t.Fatal("Stop returned before the in-flight start finished")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	assertStoppedClean(t, m, path, <-started)
}

func TestStopAfterStartReleasesClient(t *testing.T) {
	m, path := newStoppableManager(t)
	m.openClientAndAllocateServicesHook = func(context.Context) error { return openFakeClient(m, path) }
	if err := m.StartCoreContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !processHoldsPath(t, path) {
		t.Fatal("control device fd is not open after a successful start")
	}
	if err := m.Stop(); err != nil {
		t.Fatal(err)
	}
	if processHoldsPath(t, path) {
		t.Fatal("control device fd leaked after Stop")
	}
}
