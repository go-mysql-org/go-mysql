package canal

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Calls made within the same second used to return the same ServerID.
func TestNewDefaultConfigServerID(t *testing.T) {
	ids := make(map[uint32]struct{})

	for range 10 {
		id := NewDefaultConfig().ServerID

		require.GreaterOrEqual(t, id, uint32(1001))
		require.LessOrEqual(t, id, uint32(2000))

		ids[id] = struct{}{}
	}

	require.Greater(t, len(ids), 1, "expected multiple distinct ServerIDs")
}

func TestSyncerEventCacheLimits(t *testing.T) {
	cfg, err := NewConfig("event_cache_bytes = 4194304")
	require.NoError(t, err)
	cfg.EventCacheCount = 7

	c := &Canal{cfg: cfg}
	syncerCfg := c.baseSyncerConfig()
	require.Equal(t, 7, syncerCfg.EventCacheCount)
	require.Equal(t, 4<<20, syncerCfg.EventCacheBytes)
}
