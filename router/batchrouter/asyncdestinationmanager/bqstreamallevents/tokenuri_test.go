package bqstreamallevents

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func TestWriterForTableChecksTokenURI(t *testing.T) {
	cfg := destConfig{ProjectID: "p", Namespace: "ns", Credentials: `{"type":"service_account","token_uri":"https://attacker.example/token"}`}
	newWriter := func(conf *config.Config) (int, error) {
		m := newManager(conf, logger.NOP, stats.NOP, &backendconfig.DestinationT{
			ID: "dest", WorkspaceID: "ws", DestinationDefinition: backendconfig.DestinationDefinitionT{Name: whutils.BQStreamAllEvents},
		})
		var calls int
		m.streamWriterFactory = &mockStreamWriterFactory{newTableStreamWriterOutputMap: map[string]func(context.Context, destConfig, string, whutils.ModelTableSchema) (*tableStreamWriter, error){
			"t": func(context.Context, destConfig, string, whutils.ModelTableSchema) (*tableStreamWriter, error) {
				calls++
				return &tableStreamWriter{}, nil
			},
		}}
		_, err := m.writerForTable(t.Context(), cfg, "t", nil)
		return calls, err
	}

	calls, err := newWriter(config.New())
	require.NoError(t, err, "off by default")
	require.Equal(t, 1, calls)

	conf := config.New()
	conf.Set("FileManager.testConfigMode", "block")
	calls, err = newWriter(conf)
	require.ErrorIs(t, err, testconfig.ErrBlocked)
	require.Zero(t, calls, "no client is built, so no token request is made")
}
