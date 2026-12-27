package nutsdb

import (
	"bufio"
	"errors"
	"io"
	"os"

	"github.com/nutsdb/nutsdb/internal/core"
)

// fileRecovery scans a data file or bucket metadata file.
type fileRecovery struct {
	fd        *os.File
	reader    *bufio.Reader
	size      int64
	closed    bool
	readerOff int64 // offset of the next byte during an entry scan
	header    [core.MaxEntryHeaderSize]byte
}

// Data files are preallocated. Limit read-ahead so that finding the end of
// a short log doesn't require reading megabytes of the unused suffix.
func newFileRecovery(path string, bufSize int) (*fileRecovery, error) {
	return openRecoveryFile(path, min(calBufferSize(bufSize), 64*KB))
}

func openRecoveryFile(path string, bufSize int) (fr *fileRecovery, err error) {
	fd, err := os.OpenFile(path, os.O_RDWR, os.ModePerm)
	if err != nil {
		return nil, err
	}
	fileInfo, err := fd.Stat()
	if err != nil {
		return nil, err
	}
	return &fileRecovery{
		fd:     fd,
		reader: bufio.NewReaderSize(fd, bufSize),
		size:   fileInfo.Size(),
		closed: false,
	}, nil
}

// readEntry will read an Entry from disk.
func (fr *fileRecovery) readEntry(off int64) (e *core.Entry, err error) {
	e, _, err = fr.readEntryWithSize(off)
	return e, err
}

// readEntryWithSize reads an Entry from disk and also reports the full entry byte
// length (headerSize + payloadSize) when the header decoded cleanly, so callers
// can distinguish a torn tail from mid-file corruption.
func (fr *fileRecovery) readEntryWithSize(off int64) (e *core.Entry, entryLen int64, err error) {
	if off >= fr.size {
		return nil, 0, io.EOF
	}
	if off < 0 {
		return nil, 0, os.ErrInvalid
	}

	// Keep isolated reads from disturbing the scan or fetching a whole buffer.
	buf := fr.header[:min(int64(len(fr.header)), fr.size-off)]
	sequential := off == fr.readerOff && !fr.closed && len(buf) <= fr.reader.Size()
	var n int
	if sequential {
		// Save the bytes for CRC verification before advancing the reader.
		var peek []byte
		peek, err = fr.reader.Peek(len(buf))
		n = copy(buf, peek)
	} else {
		n, err = fr.fd.ReadAt(buf, off)
	}
	// A short lookahead at EOF can still contain a complete entry.
	if err != nil && (err != io.EOF || n == 0) {
		return nil, 0, err
	}
	buf = buf[:n]

	e = new(core.Entry)
	headerSize, err := e.ParseMeta(buf)
	if err != nil {
		return nil, 0, err
	}

	if e.IsZero() {
		return nil, 0, nil
	}

	payloadSize := e.Meta.PayloadSize()
	// Bound payloadSize against the remaining file bytes before allocating so a
	// corrupted varint in a torn header cannot trigger an OOM panic. Return ErrCrc
	// with entryLen = fr.size - off so active-file recovery still treats it as a
	// torn tail (isTornTailAfter(fr.size) == true), while sealed files fail Open.
	if payloadSize < 0 || payloadSize > fr.size-off-headerSize {
		return nil, fr.size - off, ErrCrc
	}
	entryLen = headerSize + payloadSize

	dataBuf := make([]byte, payloadSize)
	copied := copy(dataBuf, buf[headerSize:])
	consumed := headerSize + int64(copied)
	if sequential {
		// Discard only bytes belonging to this entry, all already peeked.
		_, _ = fr.reader.Discard(int(consumed))
		n, err := io.ReadFull(fr.reader, dataBuf[copied:])
		fr.readerOff += consumed + int64(n)
		if err != nil {
			return nil, entryLen, err
		}
	} else if copied < len(dataBuf) {
		if n, err := fr.fd.ReadAt(dataBuf[copied:], off+consumed); err != nil {
			if err == io.EOF && n > 0 {
				err = io.ErrUnexpectedEOF
			}
			return nil, entryLen, err
		}
	}

	err = e.ParsePayload(dataBuf)
	if err != nil {
		return nil, entryLen, err
	}

	crc := e.GetCrc(buf[:headerSize])
	if crc != e.Meta.Crc {
		return nil, entryLen, ErrCrc
	}

	return e, entryLen, nil
}

// isTornTailAfter reports whether no further non-zero record header exists at
// or after nextOff, distinguishing an incomplete active-file tail from mid-file corruption.
func (fr *fileRecovery) isTornTailAfter(nextOff int64) (bool, error) {
	if nextOff >= fr.size {
		return true, nil
	}
	remain := fr.size - nextOff
	if remain < core.MinEntryHeaderSize {
		return true, nil
	}
	size := int64(core.MaxEntryHeaderSize)
	if remain < size {
		size = remain
	}
	buf := make([]byte, size)
	n, err := fr.fd.ReadAt(buf, nextOff)
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	if int64(n) < core.MinEntryHeaderSize {
		return true, nil
	}
	var probe core.Entry
	if _, perr := probe.ParseMeta(buf[:n]); perr != nil {
		return true, nil
	}
	return probe.IsZero(), nil
}

func (fr *fileRecovery) readBucket() (b *core.Bucket, err error) {
	buf := make([]byte, core.BucketMetaSize)
	_, err = io.ReadFull(fr.reader, buf)
	if err != nil {
		return nil, err
	}
	meta := new(core.BucketMeta)
	meta.Decode(buf)
	if *meta == (core.BucketMeta{}) {
		// A zero header is only an end marker if the entire suffix is zero.
		for {
			c, err := fr.reader.ReadByte()
			if err != nil {
				return nil, err
			}
			if c != 0 {
				return nil, core.ErrBucketCrcInvalid
			}
		}
	}
	bucket := new(core.Bucket)
	bucket.Meta = meta
	dataBuf := make([]byte, meta.Size)
	_, err = io.ReadFull(fr.reader, dataBuf)
	if err != nil {
		return nil, err
	}
	err = bucket.Decode(dataBuf)
	if err != nil {
		return nil, err
	}

	if bucket.GetCRC(buf, dataBuf) != bucket.Meta.Crc {
		return nil, core.ErrBucketCrcInvalid
	}

	return bucket, nil
}

// calBufferSize calculates the buffer size of bufio.Reader
// if the size < 4 * KB, use 4 * KB as the size of buffer in bufio.Reader
// if the size > 4 * KB, use the nearly blockSize buffer as the size of buffer in bufio.Reader
func calBufferSize(size int) int {
	blockSize := 4 * KB
	if size < blockSize {
		return blockSize
	}
	hasRest := (size%blockSize == 0)
	if hasRest {
		return (size/blockSize + 1) * blockSize
	}
	return size
}

func (fr *fileRecovery) zeroTail(off int64) error {
	if off < 0 || off >= fr.size {
		return nil
	}
	fr.readerOff = -1 // Tail writes invalidate any buffered entries.
	const chunkSize = 32 * 1024
	buf := make([]byte, chunkSize)
	zeros := make([]byte, chunkSize)
	wrote := false
	// Zero chunks from EOF back to off so a crash mid-zero never clears off
	// while leaving later garbage past chunk 0 untouched on the next Open.
	for end := fr.size; end > off; {
		start := end - chunkSize
		if start < off {
			start = off
		}
		n := int(end - start)
		nr, err := fr.fd.ReadAt(buf[:n], start)
		if nr > 0 {
			for _, b := range buf[:nr] {
				if b != 0 {
					if _, werr := fr.fd.WriteAt(zeros[:nr], start); werr != nil {
						return werr
					}
					wrote = true
					break
				}
			}
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		end = start
	}
	if wrote {
		return fr.fd.Sync()
	}
	return nil
}

func (fr *fileRecovery) release() error {
	if fr.closed {
		return nil
	}
	fr.closed = true
	return fr.fd.Close()
}
