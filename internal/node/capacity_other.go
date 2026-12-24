//go:build !windows

package node

import "errors"

func DiskCapacity(path string) (int64, int64, error) {
	return 0, 0, errors.New("disk capacity detection is not implemented for this operating system")
}
