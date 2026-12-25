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
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
)

const (
	cloudUploadPartSizeBytes      = 8 * 1024 * 1024
	cloudMultipartUploadThreshold = 16 * 1024 * 1024
	cloudChecksumReadBufBytes     = 256 * 1024
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// computeFileCRC32C streams path from disk and returns its byte size and S3 CRC32C checksum.
func computeFileCRC32C(path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return 0, "", err
	}
	size := info.Size()
	if size < cloudMultipartUploadThreshold {
		sum, readErr := hashReaderCRC32C(f)
		if readErr != nil {
			return 0, "", readErr
		}
		return size, encodeCRC32C(sum), nil
	}

	var partChecksums []byte
	var partCount int
	var readTotal int64
	for readTotal < size {
		remaining := size - readTotal
		chunkLen := int64(cloudUploadPartSizeBytes)
		if remaining < chunkLen {
			chunkLen = remaining
		}
		sum, readErr := hashReaderCRC32C(io.LimitReader(f, chunkLen))
		if readErr != nil {
			return 0, "", readErr
		}
		var be [4]byte
		binary.BigEndian.PutUint32(be[:], sum)
		partChecksums = append(partChecksums, be[:]...)
		partCount++
		readTotal += chunkLen
	}
	composite := crc32.Checksum(partChecksums, crc32cTable)
	return size, fmt.Sprintf("%s-%d", encodeCRC32C(composite), partCount), nil
}

func hashReaderCRC32C(r io.Reader) (uint32, error) {
	h := crc32.New(crc32cTable)
	buf := make([]byte, cloudChecksumReadBufBytes)
	if _, err := io.CopyBuffer(h, r, buf); err != nil {
		return 0, err
	}
	return h.Sum32(), nil
}

func encodeCRC32C(sum uint32) string {
	var be [4]byte
	binary.BigEndian.PutUint32(be[:], sum)
	return base64.StdEncoding.EncodeToString(be[:])
}
