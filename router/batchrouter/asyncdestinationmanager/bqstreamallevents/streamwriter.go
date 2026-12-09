package bqstreamallevents

import (
	"context"
	"errors"
	"fmt"

	"cloud.google.com/go/bigquery"
	managedwriter "cloud.google.com/go/bigquery/storage/managedwriter"
	"cloud.google.com/go/bigquery/storage/managedwriter/adapt"
	"google.golang.org/api/option"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/googleutil"

	"github.com/rudderlabs/rudder-server/utils/misc"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// NewTableStreamWriterFactory returns a factory for the destination's table stream writers. The workspace ID
// is the session name of the AWS role assumed for workload identity federation.
func NewTableStreamWriterFactory(conf *config.Config, workspaceID string, maxInflightRequests int, maxInflightBytes int64) StreamWriterFactory {
	return &streamWriterFactoryImpl{
		conf:                conf,
		workspaceID:         workspaceID,
		maxInflightRequests: maxInflightRequests,
		maxInflightBytes:    maxInflightBytes,
	}
}

// NewTableStreamWriter creates a managed stream for the table, with bounded
// in-flight appends for backpressure.
//
// Each writer dials its own client so that evicting a writer (e.g. after a
// table is deleted and re-created) also discards its gRPC connection: the
// Storage Write API resolves the default stream through connection-cached
// table metadata, and appends over an existing connection can keep failing
// with NotFound long after the table exists again. A fresh connection
// resolves the new table generation immediately.
func (s *streamWriterFactoryImpl) NewTableStreamWriter(ctx context.Context, destConf destConfig, tableName string, tableSchema whutils.ModelTableSchema) (*tableStreamWriter, error) {
	authOption, err := s.authOption(ctx, destConf)
	if err != nil {
		return nil, err
	}

	client, err := managedwriter.NewClient(ctx, destConf.ProjectID, authOption)
	if err != nil {
		return nil, fmt.Errorf("creating managedwriter client: %w", err)
	}
	defer func() {
		if err != nil {
			_ = client.Close()
		}
	}()

	descriptor, err := descriptorForSchema(tableSchema)
	if err != nil {
		return nil, fmt.Errorf("converting schema: %w", err)
	}

	descProto, err := adapt.NormalizeDescriptor(descriptor)
	if err != nil {
		return nil, fmt.Errorf("normalizing descriptor: %w", err)
	}

	destinationTable := fmt.Sprintf("projects/%s/datasets/%s/tables/%s", destConf.ProjectID, destConf.Namespace, tableName)
	stream, err := client.NewManagedStream(ctx,
		managedwriter.WithType(managedwriter.DefaultStream),
		managedwriter.WithDestinationTable(destinationTable),
		managedwriter.WithSchemaDescriptor(descProto),
		managedwriter.WithMaxInflightRequests(s.maxInflightRequests),
		managedwriter.WithMaxInflightBytes(int(s.maxInflightBytes)),
	)
	if err != nil {
		return nil, fmt.Errorf("creating managed stream: %w", err)
	}
	return &tableStreamWriter{writer: &streamWriterImpl{stream: stream, client: client}, descriptor: descriptor}, nil
}

// authOption authenticates the Storage Write API client.
//
// With authMethod "workloadIdentityFederation", no credentials are used: RudderStack's federation role is assumed with
// the workspace ID as the session name and exchanged through the customer's workload identity pool. The customer's
// target service account is impersonated when set; otherwise the federated token is used directly.
//
// Otherwise (authMethod "serviceAccountKey" or absent) `credentials` must be a service account key.
func (s *streamWriterFactoryImpl) authOption(ctx context.Context, destConf destConfig) (option.ClientOption, error) {
	if destConf.AuthMethod == googleutil.AuthMethodWorkloadIdentityFederation {
		roleARN, region := misc.GetRudderGCPFederationAWSRoleAndRegion(s.conf)
		ts, err := googleutil.AWSFederatedTokenSource(ctx, googleutil.AWSFederationConfig{
			ProjectNumber:        destConf.WorkloadIdentityProjectNumber,
			PoolID:               destConf.WorkloadIdentityPoolID,
			ProviderID:           destConf.WorkloadIdentityProviderID,
			TargetServiceAccount: destConf.WorkloadIdentityTargetServiceAccount,
			WorkspaceID:          s.workspaceID,
			RoleARN:              roleARN,
			Region:               region,
		}, []string{bigquery.Scope})
		if err != nil {
			return nil, fmt.Errorf("workload identity federation: %w", err)
		}
		return option.WithTokenSource(ts), nil
	}
	credBytes := []byte(destConf.Credentials)
	if err := googleutil.CompatibleServiceAccountJSON(credBytes); err != nil {
		return nil, fmt.Errorf("incompatible credentials: %w", err)
	}
	return option.WithAuthCredentialsJSON(option.ServiceAccount, credBytes), nil
}

// AppendRows appends the given data to the stream.
func (s *streamWriterImpl) AppendRows(ctx context.Context, data [][]byte) (AppendResult, error) {
	return s.stream.AppendRows(ctx, data)
}

// Close closes the stream and its client; they share one lifecycle.
func (s *streamWriterImpl) Close() error {
	return errors.Join(s.stream.Close(), s.client.Close())
}

// AppendRows appends the pre-encoded rows through the stream and waits for the
// append to be acknowledged. A read lock is held for the call so an eviction
// (Close) cannot race the in-flight append, while concurrent appends from other
// workers sharing this writer (the discards stream) still proceed in parallel.
// It returns errWriterClosed if the writer has already been evicted, so the
// caller retries against a freshly built writer.
func (t *tableStreamWriter) AppendRows(ctx context.Context, data [][]byte) error {
	t.writerMu.RLock()
	defer t.writerMu.RUnlock()

	if t.closed {
		return errWriterClosed
	}

	appendResult, err := t.writer.AppendRows(ctx, data)
	if err != nil {
		return fmt.Errorf("appending rows: %w", err)
	}

	_, err = appendResult.GetResult(ctx)
	if err != nil {
		return fmt.Errorf("getting full response: %w", err)
	}

	return nil
}

// Close closes the stream writer once, taking the exclusive lock so it never
// runs concurrently with an in-flight append.
func (t *tableStreamWriter) Close() error {
	t.writerMu.Lock()
	defer t.writerMu.Unlock()

	if t.closed {
		return nil
	}
	t.closed = true
	return t.writer.Close()
}
