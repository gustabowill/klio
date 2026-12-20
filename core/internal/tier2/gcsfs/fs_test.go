/*
Copyright © contributors to CloudNativePG, established as
CloudNativePG a Series of LF Projects, LLC.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

SPDX-License-Identifier: Apache-2.0
*/

package gcsfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

const (
	testBucket  = "klio"
	testCluster = "cluster"

	testWALDirectory = testCluster + "/0000000100000000"
	testWAL          = testWALDirectory + "/000000010000000000000001"
)

// newTestServer starts a GCS emulator, working in memory, with one bucket.
func newTestServer(t *testing.T) *fakestorage.Server {
	t.Helper()

	server, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	require.NoError(t, err)
	t.Cleanup(server.Stop)

	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: testBucket})

	return server
}

// newTestFs creates a filesystem over the bucket of a new emulator.
func newTestFs(t *testing.T) (*Fs, *storage.BucketHandle) {
	t.Helper()

	bucket := newTestServer(t).Client().Bucket(testBucket)

	return New(context.Background(), bucket), bucket
}

// objectNames lists the names of the objects stored in the bucket.
func objectNames(t *testing.T, bucket *storage.BucketHandle) []string {
	t.Helper()

	var names []string

	objects := bucket.Objects(context.Background(), nil)
	for {
		attrs, err := objects.Next()
		if errors.Is(err, iterator.Done) {
			return names
		}
		require.NoError(t, err)

		names = append(names, attrs.Name)
	}
}

// putObject stores an object without going through the filesystem.
func putObject(t *testing.T, bucket *storage.BucketHandle, name string, content []byte) {
	t.Helper()

	writer := bucket.Object(name).NewWriter(context.Background())
	_, err := writer.Write(content)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
}

func requireNotExist(t *testing.T, err error) {
	t.Helper()

	require.Error(t, err)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.True(t, os.IsNotExist(err), "os.IsNotExist(%v) should be true", err)
}

func TestObjectName(t *testing.T) {
	tests := map[string]string{
		"":                       "",
		".":                      "",
		"/":                      "",
		"file":                   "file",
		"/file":                  "file",
		"./file":                 "file",
		"prefix/wals":            "prefix/wals",
		"prefix/wals/":           "prefix/wals",
		"prefix//wals/./file":    "prefix/wals/file",
		"/prefix/wals/../file":   "prefix/file",
		"../../outside":          "outside",
		"prefix/wals/file.ext":   "prefix/wals/file.ext",
		"prefix/wals/a b/c+d=e?": "prefix/wals/a b/c+d=e?",
	}

	for name, want := range tests {
		require.Equal(t, want, objectName(name), "objectName(%q)", name)
	}
}

func TestWriteThenRead(t *testing.T) {
	fs, bucket := newTestFs(t)
	content := []byte("the content of the file")

	file, err := fs.OpenFile("prefix/wals/repository.config", os.O_WRONLY|os.O_CREATE, 0o600)
	require.NoError(t, err)
	n, err := file.Write(content)
	require.NoError(t, err)
	require.Equal(t, len(content), n)
	require.NoError(t, file.Close())

	require.Equal(t, []string{"prefix/wals/repository.config"}, objectNames(t, bucket))

	info, err := fs.Stat("prefix/wals/repository.config")
	require.NoError(t, err)
	require.Equal(t, "repository.config", info.Name())
	require.Equal(t, int64(len(content)), info.Size())
	require.False(t, info.IsDir())
	require.False(t, info.ModTime().IsZero())

	file, err = fs.OpenFile("prefix/wals/repository.config", os.O_RDONLY, 0)
	require.NoError(t, err)
	got, err := io.ReadAll(file)
	require.NoError(t, err)
	require.Equal(t, content, got)

	// The end of the file is reported as for any other file
	n, err = file.Read(make([]byte, 1))
	require.Equal(t, 0, n)
	require.ErrorIs(t, err, io.EOF)

	info, err = file.Stat()
	require.NoError(t, err)
	require.Equal(t, int64(len(content)), info.Size())

	require.NoError(t, file.Close())
	require.ErrorIs(t, file.Close(), os.ErrClosed)
}

func TestMissingFile(t *testing.T) {
	fs, _ := newTestFs(t)

	_, err := fs.Stat("missing")
	requireNotExist(t, err)

	_, err = fs.Open("missing")
	requireNotExist(t, err)

	_, err = fs.OpenFile("cluster/missing", os.O_RDONLY, 0)
	requireNotExist(t, err)

	_, err = afero.ReadDir(fs, "cluster")
	requireNotExist(t, err)

	exists, err := afero.Exists(fs, "missing")
	require.NoError(t, err)
	require.False(t, exists)
}

// An error of the service must not be mistaken for a missing file: the
// repositories are created when their directory looks empty.
func TestMissingBucketIsNotAMissingFile(t *testing.T) {
	client := newTestServer(t).Client()
	fs := New(context.Background(), client.Bucket("another-bucket"))

	_, err := fs.Stat("file")
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrNotExist)

	_, err = fs.Open("file")
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrNotExist)

	_, err = afero.ReadDir(fs, ".")
	require.Error(t, err)
	require.NotErrorIs(t, err, os.ErrNotExist)
}

func TestFileIsStoredWhenClosed(t *testing.T) {
	fs, bucket := newTestFs(t)
	content := bytes.Repeat([]byte("0123456789abcdef"), 1<<16)

	require.NoError(t, fs.MkdirAll(testWALDirectory, 0o750))

	file, err := fs.OpenFile(testWAL, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	_, err = file.Write(content[:len(content)/2])
	require.NoError(t, err)
	require.NoError(t, file.Sync())

	// Nothing is visible while the file is being written
	require.Empty(t, objectNames(t, bucket))
	_, err = fs.Stat(testWAL)
	requireNotExist(t, err)
	_, err = afero.ReadDir(fs, testWALDirectory)
	requireNotExist(t, err)

	info, err := file.Stat()
	require.NoError(t, err)
	require.Equal(t, int64(len(content)/2), info.Size())

	_, err = file.Write(content[len(content)/2:])
	require.NoError(t, err)
	require.NoError(t, file.Close())

	require.Equal(t, []string{testWAL}, objectNames(t, bucket))
	got, err := afero.ReadFile(fs, testWAL)
	require.NoError(t, err)
	require.Equal(t, content, got)

	_, err = file.Write([]byte("more"))
	require.ErrorIs(t, err, os.ErrClosed)
	require.ErrorIs(t, file.Close(), os.ErrClosed)
}

func TestAbandonedWriteStoresNothing(t *testing.T) {
	fs, bucket := newTestFs(t)

	file, err := fs.Create(testWAL)
	require.NoError(t, err)
	_, err = file.Write([]byte("content"))
	require.NoError(t, err)

	// The file is never closed, as when the process dies
	require.Empty(t, objectNames(t, bucket))
}

func TestOverwrite(t *testing.T) {
	fs, bucket := newTestFs(t)

	for _, content := range []string{"the first content, which is longer", "the second"} {
		file, err := fs.OpenFile(testWAL, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		require.NoError(t, err)
		_, err = file.WriteString(content)
		require.NoError(t, err)
		require.NoError(t, file.Close())

		got, err := afero.ReadFile(fs, testWAL)
		require.NoError(t, err)
		require.Equal(t, content, string(got))
	}

	require.Equal(t, []string{testWAL}, objectNames(t, bucket))
}

func TestEmptyFile(t *testing.T) {
	fs, _ := newTestFs(t)

	require.NoError(t, afero.WriteFile(fs, testWAL, nil, 0o600))

	info, err := fs.Stat(testWAL)
	require.NoError(t, err)
	require.Zero(t, info.Size())

	got, err := afero.ReadFile(fs, testWAL)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestExclusiveCreate(t *testing.T) {
	fs, _ := newTestFs(t)

	file, err := fs.OpenFile(testWAL, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	require.NoError(t, err)
	_, err = file.WriteString("first")
	require.NoError(t, err)
	require.NoError(t, file.Close())

	file, err = fs.OpenFile(testWAL, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	require.NoError(t, err)
	_, err = file.WriteString("second")
	require.NoError(t, err)
	require.ErrorIs(t, file.Close(), os.ErrExist)

	got, err := afero.ReadFile(fs, testWAL)
	require.NoError(t, err)
	require.Equal(t, "first", string(got))
}

// failingTransport fails the uploads while it is told to.
type failingTransport struct {
	http.RoundTripper

	failUploads atomic.Bool
}

func (f *failingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if f.failUploads.Load() && request.Method != http.MethodGet {
		return &http.Response{
			StatusCode: http.StatusForbidden,
			Status:     "403 Forbidden",
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body: io.NopCloser(bytes.NewBufferString(
				`{"error":{"code":403,"message":"access denied","errors":[{"reason":"forbidden"}]}}`)),
			Request: request,
		}, nil
	}

	return f.RoundTripper.RoundTrip(request)
}

func TestFailedUploadIsReportedAndStoresNothing(t *testing.T) {
	ctx := context.Background()
	transport := &failingTransport{RoundTripper: newTestServer(t).HTTPClient().Transport}

	client, err := storage.NewClient(ctx,
		option.WithHTTPClient(&http.Client{Transport: transport}),
		option.WithoutAuthentication())
	require.NoError(t, err)

	bucket := client.Bucket(testBucket)
	fs := New(ctx, bucket)

	transport.failUploads.Store(true)

	file, err := fs.OpenFile(testWAL, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	_, err = file.WriteString("content")
	require.NoError(t, err)

	// A small file is uploaded when it is closed: the failure is reported there
	err = file.Close()
	require.Error(t, err)
	require.ErrorContains(t, err, "access denied")
	require.NotErrorIs(t, err, os.ErrNotExist)

	transport.failUploads.Store(false)

	require.Empty(t, objectNames(t, bucket))
	_, err = fs.Stat(testWAL)
	requireNotExist(t, err)
}

func TestDirectoriesAreNotStored(t *testing.T) {
	fs, bucket := newTestFs(t)

	require.NoError(t, fs.MkdirAll(".", 0o750))
	require.NoError(t, fs.MkdirAll(testWALDirectory, 0o750))
	require.NoError(t, fs.MkdirAll(testWALDirectory, 0o750))
	require.NoError(t, fs.Mkdir(testCluster, 0o750))
	require.Empty(t, objectNames(t, bucket))

	// A directory exists as long as it holds a file
	_, err := fs.Stat(testWALDirectory)
	requireNotExist(t, err)

	require.NoError(t, afero.WriteFile(fs, testWAL, []byte("content"), 0o600))

	for _, directory := range []string{testWALDirectory, testCluster, "", "/", "."} {
		info, err := fs.Stat(directory)
		require.NoError(t, err, "Stat(%q)", directory)
		require.True(t, info.IsDir(), "Stat(%q).IsDir()", directory)
		require.True(t, info.Mode().IsDir(), "Stat(%q).Mode().IsDir()", directory)
	}

	info, err := fs.Stat(testWALDirectory)
	require.NoError(t, err)
	require.Equal(t, "0000000100000000", info.Name())

	isDirectory, err := afero.DirExists(fs, testCluster)
	require.NoError(t, err)
	require.True(t, isDirectory)

	require.NoError(t, fs.Remove(testWAL))

	_, err = fs.Stat(testWALDirectory)
	requireNotExist(t, err)
	_, err = fs.Stat(testCluster)
	requireNotExist(t, err)
}

func TestReadDir(t *testing.T) {
	fs, bucket := newTestFs(t)

	files := []string{
		testCluster + "/0000000100000000/000000010000000000000001",
		testCluster + "/0000000100000000/000000010000000000000002.partial",
		testCluster + "/0000000100000001/000000010000000100000000",
		testCluster + "/0000000200000000/000000020000000000000000",
		testCluster + "/00000002.history",
		"another-cluster/0000000100000000/000000010000000000000001",
	}
	for _, name := range files {
		require.NoError(t, afero.WriteFile(fs, name, []byte(name), 0o600))
	}

	// The empty objects some tools store to make a directory visible are
	// not files
	putObject(t, bucket, testCluster+"/", nil)
	putObject(t, bucket, testCluster+"/0000000100000001/", nil)

	entries, err := afero.ReadDir(fs, testCluster)
	require.NoError(t, err)
	require.Len(t, entries, 4)

	// The entries are sorted by name
	for _, i := range []int{0, 1, 3} {
		require.True(t, entries[i].IsDir(), "%q should be a directory", entries[i].Name())
	}
	require.Equal(t, "0000000100000000", entries[0].Name())
	require.Equal(t, "0000000100000001", entries[1].Name())
	require.Equal(t, "00000002.history", entries[2].Name())
	require.Equal(t, "0000000200000000", entries[3].Name())

	require.False(t, entries[2].IsDir())
	require.Equal(t, int64(len(files[4])), entries[2].Size())
	require.False(t, entries[2].ModTime().IsZero())

	entries, err = afero.ReadDir(fs, testCluster+"/0000000100000000")
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, "000000010000000000000001", entries[0].Name())
	require.False(t, entries[0].IsDir())
	require.Equal(t, "000000010000000000000002.partial", entries[1].Name())
	require.False(t, entries[1].IsDir())

	// The empty object of the directory is not one of its files
	entries, err = afero.ReadDir(fs, testCluster+"/0000000100000001/")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "000000010000000100000000", entries[0].Name())

	entries, err = afero.ReadDir(fs, ".")
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, "another-cluster", entries[0].Name())
	require.Equal(t, testCluster, entries[1].Name())

	_, err = afero.ReadDir(fs, "cluste")
	requireNotExist(t, err)

	// A file is not a directory
	file, err := fs.Open(files[0])
	require.NoError(t, err)
	_, err = file.Readdir(-1)
	require.ErrorIs(t, err, syscall.ENOTDIR)
	require.NoError(t, file.Close())
}

func TestReadDirOfManyFiles(t *testing.T) {
	fs, bucket := newTestFs(t)

	const count = 1100
	for i := range count {
		putObject(t, bucket, fmt.Sprintf("%s/%024X", testWALDirectory, i), nil)
	}

	entries, err := afero.ReadDir(fs, testWALDirectory)
	require.NoError(t, err)
	require.Len(t, entries, count)

	seen := make(map[string]struct{}, count)
	for _, entry := range entries {
		require.False(t, entry.IsDir())
		seen[entry.Name()] = struct{}{}
	}
	require.Len(t, seen, count)
}

func TestReaddirInBatches(t *testing.T) {
	fs, _ := newTestFs(t)

	for i := range 5 {
		require.NoError(t, afero.WriteFile(fs, fmt.Sprintf("%s/file-%d", testCluster, i), nil, 0o600))
	}

	directory, err := fs.Open(testCluster)
	require.NoError(t, err)

	var names []string
	for {
		batch, err := directory.Readdirnames(2)
		if errors.Is(err, io.EOF) {
			require.Empty(t, batch)
			break
		}
		require.NoError(t, err)
		require.LessOrEqual(t, len(batch), 2)
		names = append(names, batch...)
	}
	require.Equal(t, []string{"file-0", "file-1", "file-2", "file-3", "file-4"}, names)

	// Nothing is left, and that is not an error when everything is asked for
	rest, err := directory.Readdir(-1)
	require.NoError(t, err)
	require.Empty(t, rest)

	info, err := directory.Stat()
	require.NoError(t, err)
	require.True(t, info.IsDir())

	_, err = directory.Read(make([]byte, 1))
	require.ErrorIs(t, err, syscall.EISDIR)

	require.NoError(t, directory.Close())
	_, err = directory.Readdir(-1)
	require.ErrorIs(t, err, os.ErrClosed)
}

// Asking for a segment when only its partial file exists must report a
// missing file, not the content of the partial one.
func TestNameThatIsAPrefixOfAnotherFile(t *testing.T) {
	fs, _ := newTestFs(t)

	require.NoError(t, afero.WriteFile(fs, testWAL+".partial", []byte("partial"), 0o600))

	_, err := fs.Stat(testWAL)
	requireNotExist(t, err)

	_, err = fs.OpenFile(testWAL, os.O_RDONLY, 0)
	requireNotExist(t, err)

	err = fs.Remove(testWAL)
	requireNotExist(t, err)

	got, err := afero.ReadFile(fs, testWAL+".partial")
	require.NoError(t, err)
	require.Equal(t, "partial", string(got))
}

func TestRemove(t *testing.T) {
	fs, bucket := newTestFs(t)

	first, second := testWAL, testWALDirectory+"/000000010000000000000002"
	require.NoError(t, afero.WriteFile(fs, first, []byte("first"), 0o600))
	require.NoError(t, afero.WriteFile(fs, second, []byte("second"), 0o600))

	// A directory holding files cannot be removed
	err := fs.Remove(testWALDirectory)
	require.ErrorIs(t, err, syscall.ENOTEMPTY)
	require.Equal(t, []string{first, second}, objectNames(t, bucket))

	require.NoError(t, fs.Remove(first))
	require.Equal(t, []string{second}, objectNames(t, bucket))

	err = fs.Remove(first)
	requireNotExist(t, err)

	require.NoError(t, fs.Remove(second))
	require.Empty(t, objectNames(t, bucket))

	// The directory went away with its last file
	entries, err := afero.ReadDir(fs, testWALDirectory)
	requireNotExist(t, err)
	require.Empty(t, entries)

	err = fs.Remove(testWALDirectory)
	requireNotExist(t, err)

	require.ErrorIs(t, fs.Remove("/"), errors.ErrUnsupported)
}

func TestRemoveDirectoryMadeVisibleByAnotherTool(t *testing.T) {
	fs, bucket := newTestFs(t)

	putObject(t, bucket, testWALDirectory+"/", nil)
	putObject(t, bucket, testWAL, []byte("content"))

	require.ErrorIs(t, fs.Remove(testWALDirectory), syscall.ENOTEMPTY)

	require.NoError(t, fs.Remove(testWAL))
	entries, err := afero.ReadDir(fs, testWALDirectory)
	require.NoError(t, err)
	require.Empty(t, entries)

	require.NoError(t, fs.Remove(testWALDirectory))
	require.Empty(t, objectNames(t, bucket))
}

func TestRename(t *testing.T) {
	fs, bucket := newTestFs(t)
	content := bytes.Repeat([]byte("content"), 1<<10)

	require.NoError(t, afero.WriteFile(fs, testWAL+".partial", content, 0o600))
	require.NoError(t, afero.WriteFile(fs, testWAL, []byte("replaced"), 0o600))

	require.NoError(t, fs.Rename(testWAL+".partial", testWAL))
	require.Equal(t, []string{testWAL}, objectNames(t, bucket))

	got, err := afero.ReadFile(fs, testWAL)
	require.NoError(t, err)
	require.Equal(t, content, got)

	// Renaming a file to itself keeps it
	require.NoError(t, fs.Rename(testWAL, testWAL))
	require.Equal(t, []string{testWAL}, objectNames(t, bucket))

	err = fs.Rename(testWAL+".partial", testWAL)
	requireNotExist(t, err)
	err = fs.Rename("missing", "missing")
	requireNotExist(t, err)

	// The file that was there is untouched by the failed renames
	got, err = afero.ReadFile(fs, testWAL)
	require.NoError(t, err)
	require.Equal(t, content, got)
}

func TestSeekAndReadAt(t *testing.T) {
	fs, _ := newTestFs(t)
	content := []byte("0123456789")

	require.NoError(t, afero.WriteFile(fs, testWAL, content, 0o600))

	file, err := fs.Open(testWAL)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, file.Close())
	}()

	buffer := make([]byte, 4)

	_, err = io.ReadFull(file, buffer)
	require.NoError(t, err)
	require.Equal(t, "0123", string(buffer))

	offset, err := file.Seek(2, io.SeekCurrent)
	require.NoError(t, err)
	require.Equal(t, int64(6), offset)
	_, err = io.ReadFull(file, buffer)
	require.NoError(t, err)
	require.Equal(t, "6789", string(buffer))

	offset, err = file.Seek(-3, io.SeekEnd)
	require.NoError(t, err)
	require.Equal(t, int64(7), offset)
	rest, err := io.ReadAll(file)
	require.NoError(t, err)
	require.Equal(t, "789", string(rest))

	offset, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	require.Zero(t, offset)
	all, err := io.ReadAll(file)
	require.NoError(t, err)
	require.Equal(t, content, all)

	// Past the end there is nothing to read
	_, err = file.Seek(100, io.SeekStart)
	require.NoError(t, err)
	n, err := file.Read(buffer)
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)

	_, err = file.Seek(-1, io.SeekStart)
	require.ErrorIs(t, err, syscall.EINVAL)

	n, err = file.ReadAt(buffer, 3)
	require.NoError(t, err)
	require.Equal(t, 4, n)
	require.Equal(t, "3456", string(buffer))

	n, err = file.ReadAt(buffer, 8)
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 2, n)
	require.Equal(t, "89", string(buffer[:n]))

	n, err = file.ReadAt(buffer, 10)
	require.ErrorIs(t, err, io.EOF)
	require.Zero(t, n)

	_, err = file.Write([]byte("content"))
	require.ErrorIs(t, err, syscall.EBADF)
}

// A file is read from the object that was opened, even when it is replaced
// in the meantime.
func TestReadIsNotMixedWithANewerFile(t *testing.T) {
	fs, _ := newTestFs(t)

	require.NoError(t, afero.WriteFile(fs, testWAL, []byte("the first content"), 0o600))

	file, err := fs.Open(testWAL)
	require.NoError(t, err)

	buffer := make([]byte, 4)
	_, err = io.ReadFull(file, buffer)
	require.NoError(t, err)
	require.Equal(t, "the ", string(buffer))

	require.NoError(t, afero.WriteFile(fs, testWAL, []byte("another content"), 0o600))

	// The download restarts after the seek: the replaced object is gone,
	// and the new one must not be read in its place
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	got, err := io.ReadAll(file)
	if err == nil {
		require.Equal(t, "the first content", string(got))
	} else {
		requireNotExist(t, err)
	}

	require.NoError(t, file.Close())
}

func TestUnsupportedOperations(t *testing.T) {
	fs, _ := newTestFs(t)

	require.NoError(t, afero.WriteFile(fs, testWAL, []byte("content"), 0o600))

	_, err := fs.OpenFile(testWAL, os.O_RDWR, 0o600)
	require.ErrorIs(t, err, errors.ErrUnsupported)
	_, err = fs.OpenFile(testWAL, os.O_WRONLY|os.O_APPEND, 0o600)
	require.ErrorIs(t, err, errors.ErrUnsupported)
	_, err = fs.OpenFile("/", os.O_WRONLY|os.O_CREATE, 0o600)
	require.ErrorIs(t, err, syscall.EISDIR)

	require.ErrorIs(t, fs.RemoveAll(testCluster), errors.ErrUnsupported)
	require.ErrorIs(t, fs.Chmod(testWAL, 0o600), errors.ErrUnsupported)
	require.ErrorIs(t, fs.Chown(testWAL, 0, 0), errors.ErrUnsupported)
	require.ErrorIs(t, fs.Rename(testWAL, "/"), errors.ErrUnsupported)

	file, err := fs.Create(testWAL)
	require.NoError(t, err)
	_, err = file.WriteAt([]byte("content"), 3)
	require.ErrorIs(t, err, errors.ErrUnsupported)
	_, err = file.Seek(0, io.SeekStart)
	require.ErrorIs(t, err, errors.ErrUnsupported)
	require.ErrorIs(t, file.Truncate(0), errors.ErrUnsupported)
	_, err = file.Read(make([]byte, 1))
	require.ErrorIs(t, err, syscall.EBADF)
	require.NoError(t, file.Close())

	require.Equal(t, fsName, fs.Name())
}

// The WAL consumer, the WAL server and the retention sweeper use the
// filesystem at the same time.
func TestConcurrentUse(t *testing.T) {
	fs, _ := newTestFs(t)

	const (
		writers = 8
		files   = 10
	)

	var group sync.WaitGroup
	failures := make(chan error, writers*files)

	for writer := range writers {
		group.Go(func() {
			for i := range files {
				name := fmt.Sprintf("%s/%016X/%024X", testCluster, writer, i)
				content := []byte(name)

				if err := afero.WriteFile(fs, name, content, 0o600); err != nil {
					failures <- err
					continue
				}

				got, err := afero.ReadFile(fs, name)
				if err != nil {
					failures <- err
					continue
				}
				if !bytes.Equal(content, got) {
					failures <- fmt.Errorf("unexpected content in %s: %q", name, got)
				}

				if _, err := afero.ReadDir(fs, testCluster); err != nil {
					failures <- err
				}
			}
		})
	}

	group.Wait()
	close(failures)

	for err := range failures {
		require.NoError(t, err)
	}

	entries, err := afero.ReadDir(fs, testCluster)
	require.NoError(t, err)
	require.Len(t, entries, writers)
}

// The filesystem is used behind a base path: the directory of a repository
// in the bucket.
func TestBehindBasePath(t *testing.T) {
	fs, bucket := newTestFs(t)
	repository := afero.NewBasePathFs(fs, "prefix/wals")

	entries, err := afero.ReadDir(repository, ".")
	requireNotExist(t, err)
	require.Empty(t, entries)

	require.NoError(t, repository.MkdirAll(".", 0o750))
	require.NoError(t, afero.WriteFile(repository, "repository.config", []byte("config"), 0o600))
	require.NoError(t, afero.WriteFile(repository, testWAL, []byte("wal"), 0o600))

	require.Equal(t,
		[]string{"prefix/wals/" + testWAL, "prefix/wals/repository.config"},
		objectNames(t, bucket))

	entries, err = afero.ReadDir(repository, ".")
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, testCluster, entries[0].Name())
	require.True(t, entries[0].IsDir())
	require.Equal(t, "repository.config", entries[1].Name())

	got, err := afero.ReadFile(repository, "repository.config")
	require.NoError(t, err)
	require.Equal(t, "config", string(got))

	_, err = repository.Stat("missing")
	requireNotExist(t, err)
}
