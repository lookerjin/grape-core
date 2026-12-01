package plugin

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"github.com/gofrs/flock"
)

// Change is a proposed view of the same install store. Construct the runtime
// from List, then Commit before making that runtime available to callers.
type Change struct {
	manager *Manager
	before  map[string]Record
	after   map[string]Record
	remove  string
}

// PrepareChange proposes an enabled flag change, or uninstalls name when
// enabled is nil. Preparation leaves installed metadata and files intact.
func (m *Manager) PrepareChange(name string, enabled *bool) (*Change, error) {
	state, err := m.load()
	if err != nil {
		return nil, err
	}
	rec, ok := state[name]
	if !ok {
		return nil, fmt.Errorf("plugin %q is not installed", name)
	}
	change := &Change{manager: m, before: state, after: maps.Clone(state)}
	if enabled == nil {
		if rec.Name != name || name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) || filepath.VolumeName(name) != "" {
			return nil, fmt.Errorf("invalid installed plugin name %q", name)
		}
		delete(change.after, name)
		change.remove = name
	} else {
		rec.Enabled = *enabled
		change.after[name] = rec
	}
	return change, nil
}

// List returns the proposed records without exposing mutable snapshot data.
func (c *Change) List() ([]Record, error) {
	records := listRecords(c.after)
	for i := range records {
		records[i].Components = slices.Clone(records[i].Components)
	}
	return records, nil
}

// Commit publishes the metadata only if the install store is still the one
// used to prepare the candidate. For uninstall it returns a reclaim function
// to call after the previous runtime has released the bundle.
func (c *Change) Commit() (func() error, error) {
	m := c.manager
	lock, err := m.lockWrites()
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	current, err := m.load()
	if err != nil {
		return nil, err
	}
	if !reflect.DeepEqual(current, c.before) {
		return nil, errors.New("installed plugins changed while preparing runtime")
	}
	if err := m.store(c.after); err != nil {
		return nil, err
	}
	if c.remove == "" {
		return nil, nil
	}
	return func() error { return m.reclaim(c.remove) }, nil
}

func (m *Manager) lockWrites() (*flock.Flock, error) {
	lock := flock.New(filepath.Join(m.root, "installed.json.lock"))
	if err := lock.Lock(); err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	return lock, nil
}

func (m *Manager) reclaim(name string) error {
	lock, err := m.lockWrites()
	if err != nil {
		return err
	}
	defer lock.Close()
	current, err := m.load()
	if err != nil {
		return err
	}
	if _, reinstalled := current[name]; reinstalled {
		return nil
	}
	bundle := filepath.Join(m.root, name)
	info, err := os.Lstat(bundle)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("installed bundle is not a directory")
	}
	return os.RemoveAll(bundle)
}
