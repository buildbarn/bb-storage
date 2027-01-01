//go:build linux
// +build linux

package blockdevice

import (
	"unsafe"

	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sys/unix"
)

// NewBlockDeviceFromDevice maps the entire contents of a block device
// into the address space of the current process. Access to the memory
// map is provided in the form of an io.ReaderAt/io.WriterAt.
//
// The sector size of the block device and the total number of sectors
// are also returned. It may be assumed that these remain constant over
// the lifetime of the block device and process.
//
// Writes may only occur at sector boundaries, as unaligned writes would
// cause unnecessary read operations against underlying storage.
func NewBlockDeviceFromDevice(path string) (BlockDevice, int, int64, error) {
	return newBlockDeviceFromDevice(path, defaultReadAhead)
}

func newBlockDeviceFromDevice(path string, readAhead readAheadMode) (BlockDevice, int, int64, error) {
	fd, err := unix.Open(path, unix.O_RDWR, 0)
	if err != nil {
		return nil, 0, 0, util.StatusWrapf(err, "Failed to open device node %#v", path)
	}

	// Obtain the size of the device and its individual sectors.
	var sectorSizeBytes int32
	if _, _, err := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), unix.BLKBSZGET, uintptr(unsafe.Pointer(&sectorSizeBytes))); err != 0 {
		unix.Close(fd)
		return nil, 0, 0, util.StatusWrapf(err, "Failed to obtain block size of device node %#v", path)
	}
	var deviceSizeBytes int64
	if _, _, err := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), unix.BLKGETSIZE64, uintptr(unsafe.Pointer(&deviceSizeBytes))); err != 0 {
		unix.Close(fd)
		return nil, 0, 0, util.StatusWrapf(err, "Failed to obtain size of device node %#v", path)
	}

	bd, err := newMemoryMappedBlockDevice(fd, int(deviceSizeBytes))
	if err != nil {
		unix.Close(fd)
		return nil, 0, 0, err
	}
	return configureReadAhead(bd, readAhead), int(sectorSizeBytes), deviceSizeBytes / int64(sectorSizeBytes), nil
}

type readAheadBlockDevice struct {
	*memoryMappedBlockDevice
	readAheadSizeBytes int64
}

func configureReadAhead(bd *memoryMappedBlockDevice, readAhead readAheadMode) BlockDevice {
	if readAhead == defaultReadAhead {
		return bd
	}
	if err := unix.Madvise(bd.data, unix.MADV_RANDOM); err != nil || readAhead == noReadAhead {
		return bd
	}

	// Linux caps each WILLNEED request at the larger of the device's
	// read-ahead setting and its maximum I/O size. Both ioctls use
	// 512-byte sectors regardless of the device's reported sector size.
	var readAheadSectors uintptr
	if _, _, err := unix.Syscall(unix.SYS_IOCTL, uintptr(bd.fd), unix.BLKRAGET, uintptr(unsafe.Pointer(&readAheadSectors))); err != 0 {
		readAheadSectors = 0
	}
	var maxIOSectors uint16
	if _, _, err := unix.Syscall(unix.SYS_IOCTL, uintptr(bd.fd), unix.BLKSECTGET, uintptr(unsafe.Pointer(&maxIOSectors))); err != 0 {
		maxIOSectors = 0
	}
	pageSizeBytes := int64(unix.Getpagesize())
	readAheadPages := int64(max(readAheadSectors, uintptr(maxIOSectors))) / (pageSizeBytes / 512)
	// Fadvise includes partial pages at both ends. Leave room for the
	// extra page an unaligned range can span, with a one-page minimum.
	return &readAheadBlockDevice{
		memoryMappedBlockDevice: bd,
		readAheadSizeBytes:      max(1, min(readAheadPages-1, int64(len(bd.data))/pageSizeBytes)) * pageSizeBytes,
	}
}

func (bd *readAheadBlockDevice) ReadAt(p []byte, off int64) (int, error) {
	if len(p) > 0 && off >= 0 && off < int64(len(bd.data)) {
		end := off + min(int64(len(p)), int64(len(bd.data))-off)
		for start := off; start < end; {
			size := min(bd.readAheadSizeBytes, end-start)
			if err := unix.Fadvise(bd.fd, start, size, unix.FADV_WILLNEED); err != nil {
				break
			}
			start += size
		}
	}
	return bd.memoryMappedBlockDevice.ReadAt(p, off)
}
