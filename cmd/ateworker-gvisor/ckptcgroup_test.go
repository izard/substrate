//go:build linux

// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/snapshotcache"
)

const testActorUID = "0b5f3c1e-7a2d-4e8f-9c61-2d4a8b7e5f10"

type ckptFixture struct {
	root, leaf string
	actorDirs  *ateworkerpb.ActorDirs
}

// newCkptFixture makes a sandbox leaf holding the sentry with the limits runsc
// gives it: memory.max at the actor's limit and no memory.high.
func newCkptFixture(t *testing.T, sandboxPID string) ckptFixture {
	t.Helper()
	actorRoot := t.TempDir()
	f := ckptFixture{
		root: t.TempDir(),
		actorDirs: &ateworkerpb.ActorDirs{
			RootDir:       actorRoot,
			CheckpointDir: t.TempDir(),
		},
	}
	f.leaf = filepath.Join(f.root, ocispec.GVisorCgroupLeaf(testActorUID, ocispec.SandboxID))
	mustMkdir(t, f.leaf)
	mustWrite(t, filepath.Join(f.leaf, "cgroup.procs"), "100\n"+sandboxPID+"\n")
	mustWrite(t, filepath.Join(f.leaf, "memory.max"), "805306368\n")
	mustWrite(t, filepath.Join(f.leaf, "memory.high"), "max\n")
	mustWrite(t, filepath.Join(f.leaf, "memory.current"), "209715200\n")
	mustWrite(t, filepath.Join(f.leaf, "cpu.max"), "200000 100000\n")

	if sandboxPID != "" {
		pidFile := pidFilePath(f.actorDirs, ocispec.SandboxID)
		mustMkdir(t, filepath.Dir(pidFile))
		mustWrite(t, pidFile, sandboxPID+"\n")
	}
	return f
}

// limits returns the leaf's memory.max and memory.high.
func (f ckptFixture) limits(t *testing.T) (memMax, memHigh string) {
	t.Helper()
	return strings.TrimSpace(mustRead(t, filepath.Join(f.leaf, "memory.max"))),
		strings.TrimSpace(mustRead(t, filepath.Join(f.leaf, "memory.high")))
}

func (f ckptFixture) wantLimits(t *testing.T, wantMax, wantHigh string) {
	t.Helper()
	if gotMax, gotHigh := f.limits(t); gotMax != wantMax || gotHigh != wantHigh {
		t.Errorf("sandbox leaf memory.max, memory.high = %q, %q; want %q, %q", gotMax, gotHigh, wantMax, wantHigh)
	}
}

// makeReadOnly makes writes to path fail, which needs a non-root user.
func makeReadOnly(t *testing.T, path string) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root can write read-only files")
	}
	if err := os.Chmod(path, 0o444); err != nil {
		t.Fatal(err)
	}
}

func mustMkdir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
}

func mustWrite(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
}

func mustRead(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestIsolateCheckpointCacheLiftsLeafLimits(t *testing.T) {
	f := newCkptFixture(t, "101")

	c, err := isolateCheckpointCache(f.root, f.actorDirs, testActorUID, 0)
	if err != nil {
		t.Fatalf("isolateCheckpointCache: %v", err)
	}
	f.wantLimits(t, "max", "max")
	// The sentry stays in its leaf, under its cpu.max, and no other cgroup is
	// made for it.
	if got := mustRead(t, filepath.Join(f.leaf, "cgroup.procs")); got != "100\n101\n" {
		t.Errorf("sandbox leaf cgroup.procs = %q, want unchanged", got)
	}
	if got := mustRead(t, filepath.Join(f.leaf, "cpu.max")); got != "200000 100000\n" {
		t.Errorf("sandbox leaf cpu.max = %q, want unchanged", got)
	}
	if entries, err := os.ReadDir(f.root); err != nil || len(entries) != 1 {
		t.Errorf("cgroup root holds %v, %v; want only the sandbox leaf", entries, err)
	}
	if !c.sentryRunning() {
		t.Error("sentryRunning() = false, want true")
	}

	if err := c.restore(); err != nil {
		t.Fatalf("restore: %v", err)
	}
	f.wantLimits(t, "805306368", "max")
}

func TestIsolateCheckpointCacheLimitsTheCache(t *testing.T) {
	// A throttled sandbox leaf (see swapMemoryMaxForHigh) has its limit in
	// memory.high.
	f := newCkptFixture(t, "101")
	mustWrite(t, filepath.Join(f.leaf, "memory.max"), "max\n")
	mustWrite(t, filepath.Join(f.leaf, "memory.high"), "805306368\n")

	c, err := isolateCheckpointCache(f.root, f.actorDirs, testActorUID, 64<<20)
	if err != nil {
		t.Fatalf("isolateCheckpointCache: %v", err)
	}
	// memory.current (200 MiB) plus the 64 MiB the cache may use.
	f.wantLimits(t, "max", strconv.Itoa(264<<20))
	if err := c.restore(); err != nil {
		t.Fatalf("restore: %v", err)
	}
	f.wantLimits(t, "max", "805306368")

	if _, err := isolateCheckpointCache(f.root, f.actorDirs, testActorUID, 0); err != nil {
		t.Fatalf("isolateCheckpointCache: %v", err)
	}
	f.wantLimits(t, "max", "max")
}

func TestIsolateCheckpointCacheWithoutMemoryController(t *testing.T) {
	f := newCkptFixture(t, "101")
	for _, name := range []string{"memory.max", "memory.high", "memory.current"} {
		if err := os.Remove(filepath.Join(f.leaf, name)); err != nil {
			t.Fatal(err)
		}
	}

	c, err := isolateCheckpointCache(f.root, f.actorDirs, testActorUID, 64<<20)
	if err != nil {
		t.Fatalf("isolateCheckpointCache: %v", err)
	}
	if err := c.restore(); err != nil {
		t.Errorf("restore: %v", err)
	}
	for _, name := range []string{"memory.max", "memory.high"} {
		if _, err := os.Stat(filepath.Join(f.leaf, name)); !os.IsNotExist(err) {
			t.Errorf("%s created in a leaf without the memory controller: stat err = %v", name, err)
		}
	}
}

func TestIsolateCheckpointCacheWithoutPIDFile(t *testing.T) {
	f := newCkptFixture(t, "")

	if _, err := isolateCheckpointCache(f.root, f.actorDirs, testActorUID, 0); err == nil {
		t.Fatal("isolateCheckpointCache succeeded with no sandbox pid file")
	}
	f.wantLimits(t, "805306368", "max")
}

func TestIsolateCheckpointCacheRejectsPIDOutsideSandboxLeaf(t *testing.T) {
	f := newCkptFixture(t, "101")
	mustWrite(t, filepath.Join(f.leaf, "cgroup.procs"), "100\n")

	if _, err := isolateCheckpointCache(f.root, f.actorDirs, testActorUID, 0); err == nil {
		t.Fatal("isolateCheckpointCache succeeded with the pid outside the sandbox leaf")
	}
	f.wantLimits(t, "805306368", "max")
}

func TestIsolateCheckpointCacheRollsBackOnFailure(t *testing.T) {
	f := newCkptFixture(t, "101")
	mustWrite(t, filepath.Join(f.leaf, "memory.max"), "max\n")
	mustWrite(t, filepath.Join(f.leaf, "memory.high"), "805306368\n")
	// memory.high is lifted first; a failure to lift memory.max puts it back
	// rather than leave the leaf with no limit.
	memMax := filepath.Join(f.leaf, "memory.max")
	makeReadOnly(t, memMax)

	if _, err := isolateCheckpointCache(f.root, f.actorDirs, testActorUID, 0); err == nil {
		t.Fatal("isolateCheckpointCache succeeded with memory.max read-only")
	}
	f.wantLimits(t, "max", "805306368")
}

func TestCheckpointCgroupRestoreAfterLeafGone(t *testing.T) {
	f := newCkptFixture(t, "101")
	c, err := isolateCheckpointCache(f.root, f.actorDirs, testActorUID, 0)
	if err != nil {
		t.Fatalf("isolateCheckpointCache: %v", err)
	}
	// The leaf goes away with the sentry, so there is nothing to restore.
	if err := os.RemoveAll(f.leaf); err != nil {
		t.Fatal(err)
	}
	if err := c.restore(); err != nil {
		t.Errorf("restore with the leaf gone = %v, want nil", err)
	}
	if c.sentryRunning() {
		t.Error("sentryRunning() = true with the leaf gone")
	}
}

func TestCheckpointCgroupNilIsNoop(t *testing.T) {
	var c *checkpointCgroup
	if err := c.restore(); err != nil {
		t.Errorf("nil restore = %v", err)
	}
	if c.sentryRunning() {
		t.Error("nil sentryRunning() = true")
	}
}

func TestCheckpointIsolated(t *testing.T) {
	t.Run("lifts the limits for the checkpoint and terminates on success", func(t *testing.T) {
		f := newCkptFixture(t, "101")
		var terminated bool

		err := checkpointIsolated(
			context.Background(),
			f.root, testActorUID, 0, f.actorDirs,
			func(context.Context) error {
				f.wantLimits(t, "max", "max")
				return nil
			},
			func() error {
				terminated = true
				// Emulate runsc delete removing the leaf with the sentry.
				return os.RemoveAll(f.leaf)
			},
		)
		if err != nil {
			t.Fatalf("checkpointIsolated: %v", err)
		}
		if !terminated {
			t.Error("terminate was not called")
		}
	})

	t.Run("checkpoints without isolation when the sandbox pid is unknown", func(t *testing.T) {
		f := newCkptFixture(t, "")
		var terminated bool

		err := checkpointIsolated(
			context.Background(),
			f.root, testActorUID, 0, f.actorDirs,
			func(context.Context) error {
				f.wantLimits(t, "805306368", "max")
				return nil
			},
			func() error {
				terminated = true
				return nil
			},
		)
		if err != nil {
			t.Fatalf("checkpointIsolated: %v", err)
		}
		if !terminated {
			t.Error("terminate was not called")
		}
	})

	t.Run("restores the limits and keeps the workload alive when checkpoint fails", func(t *testing.T) {
		f := newCkptFixture(t, "101")
		var terminated bool

		err := checkpointIsolated(
			context.Background(),
			f.root, testActorUID, 0, f.actorDirs,
			func(context.Context) error {
				return errors.New("checkpoint boom")
			},
			func() error {
				terminated = true
				return nil
			},
		)
		if err == nil || !strings.Contains(err.Error(), "checkpoint boom") {
			t.Fatalf("checkpointIsolated err = %v, want checkpoint boom", err)
		}
		if terminated {
			t.Error("terminate called after the limits were restored")
		}
		f.wantLimits(t, "805306368", "max")
	})

	t.Run("terminates the workload if both checkpoint and the limits' restore fail", func(t *testing.T) {
		f := newCkptFixture(t, "101")
		var terminated bool

		err := checkpointIsolated(
			context.Background(),
			f.root, testActorUID, 0, f.actorDirs,
			func(context.Context) error {
				makeReadOnly(t, filepath.Join(f.leaf, "memory.max"))
				return errors.New("checkpoint boom")
			},
			func() error {
				terminated = true
				return os.RemoveAll(f.leaf)
			},
		)
		if err == nil {
			t.Fatal("checkpointIsolated succeeded on checkpoint error")
		}
		if !terminated {
			t.Error("terminate was not called when restore failed; the sentry would keep running without its memory.max")
		}
	})

	t.Run("does not terminate if checkpoint fails after the sandbox exited", func(t *testing.T) {
		f := newCkptFixture(t, "101")
		var terminated bool

		err := checkpointIsolated(
			context.Background(),
			f.root, testActorUID, 0, f.actorDirs,
			func(context.Context) error {
				if err := os.RemoveAll(f.leaf); err != nil {
					t.Fatal(err)
				}
				return errors.New("checkpoint boom")
			},
			func() error {
				terminated = true
				return nil
			},
		)
		if err == nil {
			t.Fatal("checkpointIsolated succeeded on checkpoint error")
		}
		if terminated {
			t.Error("terminate called for a sandbox that already exited")
		}
	})

	t.Run("restores the limits when terminate leaves the sentry running", func(t *testing.T) {
		f := newCkptFixture(t, "101")

		err := checkpointIsolated(
			context.Background(),
			f.root, testActorUID, 0, f.actorDirs,
			func(context.Context) error { return nil },
			func() error {
				// The leaf still holds the sentry.
				return errors.New("terminate boom")
			},
		)
		if err != nil {
			t.Fatalf("checkpointIsolated: %v", err)
		}
		f.wantLimits(t, "805306368", "max")
	})
}

func newRestoreDir(t *testing.T) string {
	t.Helper()
	restoreDir := filepath.Join(t.TempDir(), "restore-dir")
	mustMkdir(t, filepath.Join(restoreDir, "fs"))
	for _, name := range []string{"checkpoint.img", "pages.img", "fs/pages.img", "fs/fscheckpoint.pb", "manifest.json"} {
		mustWrite(t, filepath.Join(restoreDir, name), "staged data")
	}
	return restoreDir
}

func captureEviction(t *testing.T) <-chan []snapshotcache.File {
	t.Helper()
	evicted := make(chan []snapshotcache.File, 1)
	orig := evictCheckpointCache
	t.Cleanup(func() { evictCheckpointCache = orig })
	evictCheckpointCache = func(targets []snapshotcache.File) { evicted <- targets }
	return evicted
}

func TestDropStagedRestoreFiles(t *testing.T) {
	restoreDir := newRestoreDir(t)
	evicted := captureEviction(t)

	waitCalled := false
	dropActorCheckpointCacheAsync(context.Background(), testActorUID, restoreDir, false, func(context.Context) error {
		waitCalled = true
		return errors.New("waitRestore should not be called when !preserveRestoreDir")
	})
	if waitCalled {
		t.Fatal("waitRestore was called when !preserveRestoreDir")
	}

	for _, name := range []string{"checkpoint.img", "pages.img", "fs/pages.img"} {
		if _, err := os.Stat(filepath.Join(restoreDir, name)); !os.IsNotExist(err) {
			t.Fatalf("staged %s still exists after dropActorCheckpointCacheAsync: err=%v", name, err)
		}
	}
	for _, name := range []string{"fs/fscheckpoint.pb", "manifest.json"} {
		if _, err := os.Stat(filepath.Join(restoreDir, name)); err != nil {
			t.Fatalf("%s should be preserved: %v", name, err)
		}
	}
	select {
	case <-evicted:
		t.Fatal("dropped files were also evicted")
	default:
	}
}

// TestDropSharedRestoreFilesAfterEviction pins the case of a restore dir
// whose files are hard links into atelet's snapshot cache: unlinking them at
// once would free nothing, since the cache's link keeps the inode and its
// pages charged to the actor's cgroup, so the files are evicted from the page
// cache after the restore's page loading, as a preserved dir is, and only
// then unlinked.
func TestDropSharedRestoreFilesAfterEviction(t *testing.T) {
	restoreDir := newRestoreDir(t)
	cache := filepath.Join(t.TempDir(), "cache")
	mustMkdir(t, cache)
	for _, name := range []string{"checkpoint.img", "pages.img"} {
		if err := os.Link(filepath.Join(restoreDir, name), filepath.Join(cache, name)); err != nil {
			t.Fatal(err)
		}
	}
	evicted := captureEviction(t)
	restoreDone := make(chan struct{})

	dropActorCheckpointCacheAsync(context.Background(), testActorUID, restoreDir, false, func(ctx context.Context) error {
		select {
		case <-restoreDone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	// Nothing happens while the restore still loads pages from the files.
	select {
	case <-evicted:
		t.Fatal("evicted before the restore wait completed")
	case <-time.After(50 * time.Millisecond):
	}
	for _, name := range []string{"checkpoint.img", "pages.img", "fs/pages.img"} {
		if _, err := os.Stat(filepath.Join(restoreDir, name)); err != nil {
			t.Fatalf("%s unlinked before the restore wait completed: %v", name, err)
		}
	}

	close(restoreDone)
	select {
	case targets := <-evicted:
		if len(targets) != 3 {
			t.Errorf("evicted %d files, want the 3 data files", len(targets))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("eviction never ran after the restore wait completed")
	}
	deadline := time.Now().Add(5 * time.Second)
	for _, name := range []string{"checkpoint.img", "pages.img", "fs/pages.img"} {
		for {
			if _, err := os.Stat(filepath.Join(restoreDir, name)); os.IsNotExist(err) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s still exists after eviction", name)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	for _, name := range []string{"checkpoint.img", "pages.img"} {
		if _, err := os.Stat(filepath.Join(cache, name)); err != nil {
			t.Errorf("the cache's link to %s went with the restore dir's: %v", name, err)
		}
	}
}

func TestEvictPreservedRestoreDir(t *testing.T) {
	t.Run("evicts once the restore wait completes", func(t *testing.T) {
		restoreDir := newRestoreDir(t)
		evicted := captureEviction(t)
		restoreDone := make(chan struct{})

		dropActorCheckpointCacheAsync(context.Background(), testActorUID, restoreDir, true, func(ctx context.Context) error {
			select {
			case <-restoreDone:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})

		select {
		case <-evicted:
			t.Fatal("evicted before the restore wait completed")
		case <-time.After(50 * time.Millisecond):
		}
		close(restoreDone)
		select {
		case targets := <-evicted:
			var names []string
			for _, f := range targets {
				rel, _ := filepath.Rel(restoreDir, f.Path)
				names = append(names, rel)
			}
			slices.Sort(names)
			if want := []string{"checkpoint.img", "fs/pages.img", "pages.img"}; !slices.Equal(names, want) {
				t.Errorf("evicted %v, want %v", names, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("eviction did not run after the restore wait completed")
		}
		for _, name := range []string{"checkpoint.img", "pages.img", "fs/pages.img"} {
			if _, err := os.Stat(filepath.Join(restoreDir, name)); err != nil {
				t.Errorf("preserved %s was dropped: %v", name, err)
			}
		}
	})

	t.Run("skips eviction when the restore wait fails", func(t *testing.T) {
		restoreDir := newRestoreDir(t)
		evicted := captureEviction(t)
		waited := make(chan struct{})

		dropActorCheckpointCacheAsync(context.Background(), testActorUID, restoreDir, true, func(context.Context) error {
			defer close(waited)
			return errors.New("runsc wait boom")
		})

		<-waited
		select {
		case <-evicted:
			t.Fatal("evicted after the restore wait failed")
		case <-time.After(50 * time.Millisecond):
		}
	})

	t.Run("waits no longer than the actor is hosted", func(t *testing.T) {
		restoreDir := newRestoreDir(t)
		evicted := captureEviction(t)
		actorCtx, unhost := context.WithCancel(context.Background())
		waited := make(chan error, 1)

		dropActorCheckpointCacheAsync(actorCtx, testActorUID, restoreDir, true, func(ctx context.Context) error {
			<-ctx.Done()
			waited <- ctx.Err()
			return ctx.Err()
		})

		unhost()
		select {
		case err := <-waited:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("restore wait ended with %v, want context.Canceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("restore wait did not end when the actor was unhosted")
		}
		select {
		case <-evicted:
			t.Fatal("evicted after the actor was unhosted")
		case <-time.After(50 * time.Millisecond):
		}
	})
}
