// Copyright Dynatrace LLC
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

package client

import (
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.uber.org/zap"
)

// sstFullFS fails every sstable create with ENOSPC while full is set. WAL
// writes keep working, as they do on a real full disk while the WAL still has
// preallocated space: commits succeed and only memtable flushes fail.
type sstFullFS struct {
	vfs.FS
	full atomic.Bool
}

func (fs *sstFullFS) Create(name string) (vfs.File, error) {
	if fs.full.Load() && strings.HasSuffix(name, ".sst") {
		return nil, &os.PathError{Op: "create", Path: name, Err: syscall.ENOSPC}
	}
	return fs.FS.Create(name)
}

// setWithin runs Set and reports whether it returned within d, and its error.
func setWithin(t *testing.T, c Client, key string, value []byte, d time.Duration) (bool, error) {
	done := make(chan error, 1)
	go func() { done <- c.Set(t.Context(), key, value) }()
	select {
	case err := <-done:
		return true, err
	case <-time.After(d):
		return false, nil
	}
}

// TestWritesDoNotBlockWhenFlushesFailWithENOSPC reproduces a full disk: once
// memtable flushes fail with ENOSPC, writes must return an error instead of
// blocking forever in Pebble's write stall, and must succeed again once a
// flush succeeds.
func TestWritesDoNotBlockWhenFlushesFailWithENOSPC(t *testing.T) {
	fs := &sstFullFS{FS: vfs.NewMem()}
	c, err := NewClient("/db", zap.NewNop(), &Options{Sync: true, FS: fs})
	require.NoError(t, err)

	fs.full.Store(true)
	value := make([]byte, 64<<10)

	// Pebble stalls writes once 2 x 4 MiB of memtables wait for a flush, so
	// 64 MiB of writes is far more than enough to reach the stall.
	var refused error
	i := 0
	for ; i < 1024 && refused == nil; i++ {
		returned, err := setWithin(t, c, fmt.Sprintf("k%04d", i), value, 5*time.Second)
		require.True(t, returned, "Set %d blocked for more than 5s while sstable writes fail with ENOSPC", i)
		refused = err
	}
	require.Error(t, refused, "no write was refused while sstable writes fail with ENOSPC")
	require.ErrorIs(t, refused, ErrDiskFull)
	require.ErrorIs(t, refused, syscall.ENOSPC)
	t.Logf("first write refused: Set %d (%d KiB written before it)", i-1, (i-1)*len(value)>>10)

	// Batches that write are refused too; reads keep working.
	require.ErrorIs(t, c.Batch(t.Context(), storage.SetOperation("b", value)), ErrDiskFull)
	require.ErrorIs(t, c.Delete(t.Context(), "k0000"), ErrDiskFull)
	read := storage.GetOperation("k0000")
	require.NoError(t, c.Batch(t.Context(), read))
	require.Equal(t, value, read.Value)
	// A manual compaction would wait for a flush that cannot succeed.
	require.ErrorIs(t, c.Compact(true), ErrDiskFull)

	// Space comes back: Pebble's flush retry succeeds and writes are accepted again.
	fs.full.Store(false)
	require.Eventually(t, func() bool {
		returned, err := setWithin(t, c, "after", value, 5*time.Second)
		return returned && err == nil
	}, 10*time.Second, 10*time.Millisecond)

	got, err := c.Get(t.Context(), "after")
	require.NoError(t, err)
	require.Equal(t, value, got)
	require.NoError(t, c.Close(t.Context()))
}
