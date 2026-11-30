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
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/snapshotcache"
)

// During checkpoint, the sentry's sandbox leaf gets memory.max = "max" and a
// memory.high that leaves room for the checkpoint's page cache, so newly
// written pages.img cache does not evict the sentry's clean pages, throttle it
// under the actor's memory.high, or OOM-kill it under the actor's memory.max.
// The sentry stays in its leaf, which keeps its cpu.max: moving it into another
// cgroup would be a cgroup.procs write, which waits for an RCU grace period
// while holding the host-wide cgroup_mutex, and on a node with many CPUs and
// concurrent checkpoints that serializes them. Sandbox teardown removes the
// leaf, which reparents the cache to the worker scope for fast local Resume,
// and dropActorCheckpointCacheAsync unlinks non-preserved files in the restore
// dir or evicts preserved checkpoint page cache via POSIX_FADV_DONTNEED once
// background restore page loading completes.

// checkpointCgroup is a sandbox leaf whose memory limits are lifted for a
// checkpoint.
type checkpointCgroup struct {
	leaf string
	pid  int
	// memMax and memHigh are the leaf's limits before the checkpoint, empty if
	// the leaf does not have them.
	memMax, memHigh string
}

// isolateCheckpointCache lifts the memory limits of the actor's sandbox leaf
// for the checkpoint. cacheHigh, when set, is how much the leaf may grow
// during the checkpoint before memory.high throttles it.
func isolateCheckpointCache(root string, actorDirs *ateworkerpb.ActorDirs, actorUID string, cacheHigh int64) (*checkpointCgroup, error) {
	pid, err := readSandboxPID(actorDirs)
	if err != nil {
		return nil, err
	}

	leaf := filepath.Join(root, ocispec.GVisorCgroupLeaf(actorUID, ocispec.SandboxID))
	if !cgroupHasPID(leaf, pid) {
		return nil, fmt.Errorf("sandbox pid %d is not in cgroup %q", pid, leaf)
	}
	c := &checkpointCgroup{leaf: leaf, pid: pid}
	if c.memMax, err = readLeafFile(leaf, "memory.max"); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			// memory controller not delegated: no limits to lift
			return c, nil
		}
		return nil, err
	}
	if c.memHigh, err = readLeafFile(leaf, "memory.high"); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if c.memHigh != "" {
		high := "max"
		if cacheHigh > 0 {
			current, err := readLeafFile(leaf, "memory.current")
			if err != nil {
				return nil, err
			}
			used, err := strconv.ParseInt(current, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("while parsing memory.current %q of %q: %w", current, leaf, err)
			}
			high = strconv.FormatInt(used+cacheHigh, 10)
		}
		if err := writeExisting(filepath.Join(leaf, "memory.high"), high); err != nil {
			return nil, fmt.Errorf("while lifting memory.high of %q: %w", leaf, err)
		}
	}
	if err := writeExisting(filepath.Join(leaf, "memory.max"), "max"); err != nil {
		return nil, errors.Join(fmt.Errorf("while lifting memory.max of %q: %w", leaf, err), c.restore())
	}
	return c, nil
}

func readLeafFile(dir, name string) (string, error) {
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return "", fmt.Errorf("while reading %s of %q: %w", name, dir, err)
	}
	return strings.TrimSpace(string(b)), nil
}

// writeExisting writes a cgroup interface file without creating it, so a node
// that did not delegate the controller has nothing written.
func writeExisting(path, value string) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(value)
	return errors.Join(err, f.Close())
}

func readSandboxPID(actorDirs *ateworkerpb.ActorDirs) (int, error) {
	pidFile := pidFilePath(actorDirs, ocispec.SandboxID)
	b, err := os.ReadFile(pidFile)
	if err != nil {
		return 0, fmt.Errorf("while reading sandbox pid file %q: %w", pidFile, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 0 {
		return 0, fmt.Errorf("invalid sandbox pid %q in %q: %w", string(b), pidFile, err)
	}
	return pid, nil
}

func cgroupHasPID(dir string, pid int) bool {
	procs, err := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
	if err != nil {
		return false
	}
	return slices.Contains(strings.Fields(string(procs)), strconv.Itoa(pid))
}

// restore puts back the sandbox leaf's memory limits. It returns nil if the
// leaf is gone, since the sentry exited with it; any other failure leaves the
// sentry running without its limits, so the caller must terminate it.
func (c *checkpointCgroup) restore() error {
	if c == nil {
		return nil
	}
	var errs []error
	if c.memHigh != "" {
		errs = append(errs, writeExisting(filepath.Join(c.leaf, "memory.high"), c.memHigh))
	}
	if c.memMax != "" {
		errs = append(errs, writeExisting(filepath.Join(c.leaf, "memory.max"), c.memMax))
	}
	err := errors.Join(errs...)
	if err != nil && !cgroupExists(c.leaf) {
		return nil
	}
	return err
}

func cgroupExists(dir string) bool {
	_, err := os.Stat(dir)
	return !errors.Is(err, fs.ErrNotExist)
}

// sentryRunning reports whether the sentry is still in its sandbox leaf.
func (c *checkpointCgroup) sentryRunning() bool {
	return c != nil && cgroupHasPID(c.leaf, c.pid)
}

// checkpointIsolated lifts the sandbox leaf's memory limits, runs checkpoint,
// and tears down the workload, whose leaf removal keeps the checkpoint's page
// cache. If checkpoint fails, it puts the limits back (or terminates the
// workload if that fails). If teardown leaves the sentry running, it puts the
// limits back too.
func checkpointIsolated(
	ctx context.Context,
	cgroupRoot, actorUID string,
	cacheHigh int64,
	actorDirs *ateworkerpb.ActorDirs,
	checkpoint func(context.Context) error,
	terminate func() error,
) error {
	ckptCgroup, err := isolateCheckpointCache(cgroupRoot, actorDirs, actorUID, cacheHigh)
	if err != nil {
		slog.WarnContext(ctx, "Checkpointing without page cache isolation",
			slog.String("actorUID", actorUID), slog.Any("err", err))
	}
	terminateOnExit := true
	defer func() {
		if !terminateOnExit {
			return
		}
		_ = terminate()
		if ckptCgroup.sentryRunning() {
			if err := ckptCgroup.restore(); err != nil {
				slog.WarnContext(ctx, "Failed to restore the sandbox leaf's memory limits",
					slog.String("actorUID", actorUID), slog.Any("err", err))
			}
		}
	}()

	if err := checkpoint(ctx); err != nil {
		if rerr := ckptCgroup.restore(); rerr != nil {
			slog.WarnContext(ctx, "Failed to restore the sandbox leaf's memory limits; terminating workload",
				slog.String("actorUID", actorUID), slog.Any("err", rerr))
		} else {
			terminateOnExit = false
		}
		return err
	}
	return nil
}

func isCheckpointDataFile(name string) bool {
	ext := filepath.Ext(name)
	return ext == ".img" || ext == ".tar"
}

// evictCheckpointCache is a var so tests can observe eviction.
var evictCheckpointCache = snapshotcache.EvictWithRetries

// dropActorCheckpointCacheAsync pins the snapshot data files in restoreDir
// while the caller holds the actor lock. When the restore dir is not preserved
// and nothing else links the files, it unlinks them immediately: the kernel
// frees pages and blocks once the sentry closes its open FDs, and the actor's
// cgroup is no longer charged for them. When the restore dir is preserved, or
// a file has another link, such as atelet's snapshot cache entry it was staged
// from, so that unlinking would free nothing, it waits in the background
// (bounded by actorCtx) for async restore page loading to finish and evicts
// clean pages from the host page cache, then unlinks the files unless the
// dir is preserved.
func dropActorCheckpointCacheAsync(actorCtx context.Context, actorUID, restoreDir string, preserveRestoreDir bool, waitRestore func(context.Context) error) {
	targets := snapshotcache.FindFiles(restoreDir, isCheckpointDataFile)
	if len(targets) == 0 {
		return
	}
	if !preserveRestoreDir && !anyLinkedElsewhere(targets) {
		snapshotcache.DropFiles(targets)
		return
	}
	go func() {
		if waitRestore != nil {
			if err := waitRestore(actorCtx); err != nil {
				slog.Warn("Skipping checkpoint page cache eviction after restore wait error",
					slog.String("actorUID", actorUID), slog.Any("err", err))
				if !preserveRestoreDir {
					snapshotcache.DropFiles(targets)
				}
				return
			}
		}
		evictCheckpointCache(targets)
		if !preserveRestoreDir {
			snapshotcache.DropFiles(targets)
		}
	}()
}

// anyLinkedElsewhere reports whether any of files has a hard link besides
// the one in the restore dir.
func anyLinkedElsewhere(files []snapshotcache.File) bool {
	for _, f := range files {
		if st, ok := f.Info.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
			return true
		}
	}
	return false
}
