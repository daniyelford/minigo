package disk

import "testing"

func newTestEngine(t *testing.T, root string) (*Engine, error) {
	t.Helper()

	engine, err := New(root)
	if err != nil {
		return nil, err
	}

	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Errorf("close storage engine: %v", err)
		}
	})

	return engine, nil
}
