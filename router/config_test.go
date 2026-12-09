package router

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
)

func TestGetPartitionRouterConfigKeys(t *testing.T) {
	t.Run("with partition", func(t *testing.T) {
		require.Equal(t, []string{
			"Router.WEBHOOK.partition1.noOfWorkers",
			"Router.WEBHOOK.noOfWorkers",
			"Router.noOfWorkers",
		}, getPartitionRouterConfigKeys("noOfWorkers", "WEBHOOK", "partition1"))
	})

	t.Run("without partition", func(t *testing.T) {
		require.Equal(t, []string{
			"Router.WEBHOOK.noOfWorkers",
			"Router.noOfWorkers",
		}, getPartitionRouterConfigKeys("noOfWorkers", "WEBHOOK", ""))
	})

	t.Run("partition key overrides the destination type key for that partition only", func(t *testing.T) {
		c := config.New()
		c.Set("Router.WEBHOOK.enableDynamicBufferSizeCalculator", false)
		c.Set("Router.WEBHOOK.partition1.enableDynamicBufferSizeCalculator", true)
		load := func(partition string) bool {
			return c.GetReloadableBoolVar(true, getPartitionRouterConfigKeys("enableDynamicBufferSizeCalculator", "WEBHOOK", partition)...).Load()
		}
		require.True(t, load("partition1"))
		require.False(t, load("partition2"))
		require.False(t, load(""))
	})
}
