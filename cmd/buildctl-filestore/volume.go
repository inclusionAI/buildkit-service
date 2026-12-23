package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// claimVolume keeps concurrent processes from independently budgeting writes
// to one PV and rejects a volume mounted under the wrong shard ID after restart.
func claimVolume(dir, id string) (*os.File, error) {
	owner, err := os.OpenFile(filepath.Join(dir, "shard.owner"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(owner.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		owner.Close()
		return nil, fmt.Errorf("cannot claim shard volume: %w", err)
	}
	if err := bindShardID(dir, id, owner); err != nil {
		owner.Close()
		return nil, err
	}
	return owner, nil
}

func bindShardID(dir, id string, owner *os.File) error {
	want := id + "\n"
	data, err := io.ReadAll(io.LimitReader(owner, 256))
	if err != nil {
		return err
	}
	if len(data) > 0 {
		if string(data) != want {
			return errors.New("volume belongs to a different shard")
		}
		return nil
	}
	if _, err := io.WriteString(owner, want); err != nil {
		return err
	}
	if err := owner.Sync(); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
