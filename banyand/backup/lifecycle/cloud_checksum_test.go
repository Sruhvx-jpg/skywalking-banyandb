// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package lifecycle

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestComputeFileCRC32C(t *testing.T) {
	t.Run("small_file_flat_crc32c", func(t *testing.T) {
		data := []byte("sealed-part-metadata")
		p := filepath.Join(t.TempDir(), "meta.bin")
		require.NoError(t, os.WriteFile(p, data, 0o600))

		size, got, err := computeFileCRC32C(p)
		require.NoError(t, err)
		require.Equal(t, int64(len(data)), size)
		require.Equal(t, encodeCRC32C(crc32.Checksum(data, crc32cTable)), got)
	})

	t.Run("large_file_composite_8mib_multipart_crc32c", func(t *testing.T) {
		part1 := bytes.Repeat([]byte{0x11}, cloudUploadPartSizeBytes)
		part2 := bytes.Repeat([]byte{0x22}, cloudUploadPartSizeBytes)
		part3 := bytes.Repeat([]byte{0x33}, 1024)
		full := make([]byte, 0, len(part1)+len(part2)+len(part3))
		full = append(full, part1...)
		full = append(full, part2...)
		full = append(full, part3...)

		p := filepath.Join(t.TempDir(), "primary.bin")
		require.NoError(t, os.WriteFile(p, full, 0o600))

		var concat [12]byte
		binary.BigEndian.PutUint32(concat[0:4], crc32.Checksum(part1, crc32cTable))
		binary.BigEndian.PutUint32(concat[4:8], crc32.Checksum(part2, crc32cTable))
		binary.BigEndian.PutUint32(concat[8:12], crc32.Checksum(part3, crc32cTable))
		want := encodeCRC32C(crc32.Checksum(concat[:], crc32cTable)) + "-3"

		size, got, err := computeFileCRC32C(p)
		require.NoError(t, err)
		require.Equal(t, int64(len(full)), size)
		require.Equal(t, want, got)
	})

	t.Run("missing_file_errors", func(t *testing.T) {
		_, _, err := computeFileCRC32C(filepath.Join(t.TempDir(), "nope.bin"))
		require.Error(t, err)
	})
}
