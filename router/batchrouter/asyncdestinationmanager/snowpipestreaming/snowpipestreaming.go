package snowpipestreaming

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/hashicorp/go-retryablehttp"
	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"github.com/rudderlabs/rudder-go-kit/bytesize"
	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	"github.com/rudderlabs/rudder-go-kit/stringify"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	snowpipeapi "github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/api"
	"github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/snowpipestreaming/internal/model"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/timeutil"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/manager"
	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

func New(
	conf *config.Config,
	log logger.Logger,
	statsFactory stats.Stats,
	destination *backendconfig.DestinationT,
) *Manager {
	m := &Manager{
		appConfig: conf,
		logger: log.Child("snowpipestreaming").Withn(
			obskit.WorkspaceID(destination.WorkspaceID),
			obskit.DestinationID(destination.ID),
			obskit.DestinationType(destination.DestinationDefinition.Name),
			logger.NewStringField("id", uuid.New().String()),
		),
		statsFactory:        statsFactory,
		destination:         destination,
		now:                 timeutil.Now,
		channelCache:        sync.Map{},
		polledImportInfoMap: make(map[string]*importInfo),
	}

	m.config.client.url = conf.GetStringVar("http://localhost:9078", "SnowpipeStreaming.Client.URL")
	m.config.client.maxHTTPConnections = conf.GetIntVar(10, 1, "SnowpipeStreaming.Client.maxHTTPConnections")
	m.config.client.maxHTTPIdleConnections = conf.GetIntVar(5, 1, "SnowpipeStreaming.Client.maxHTTPIdleConnections")
	m.config.client.maxIdleConnDuration = conf.GetDurationVar(30, time.Second, "SnowpipeStreaming.Client.maxIdleConnDuration")
	m.config.client.disableKeepAlives = conf.GetBoolVar(true, "SnowpipeStreaming.Client.disableKeepAlives")
	m.config.client.timeoutDuration = conf.GetDurationVar(60, time.Second, "SnowpipeStreaming.Client.timeout")
	m.config.client.retryWaitMin = conf.GetDurationVar(100, time.Millisecond, "SnowpipeStreaming.Client.retryWaitMin")
	m.config.client.retryWaitMax = conf.GetDurationVar(10, time.Second, "SnowpipeStreaming.Client.retryWaitMax")
	m.config.client.retryMax = conf.GetIntVar(5, 1, "SnowpipeStreaming.Client.retryMax")
	m.config.instanceID = conf.GetStringVar("1", "INSTANCE_ID")
	m.config.maxBufferCapacity = conf.GetReloadableInt64Var(512*bytesize.KB, bytesize.B, "SnowpipeStreaming.maxBufferCapacity")
	m.config.stuckPipelineThreshold = conf.GetReloadableDurationVar(15, time.Minute, "SnowpipeStreaming.stuckPipelineThresholdInMinutes")
	m.config.bulkStatusBatchSize = conf.GetReloadableIntVar(100, 1, "SnowpipeStreaming.bulkStatusBatchSize")
	m.config.maxInsertRequestSizeBytes = conf.GetReloadableInt64Var(24*bytesize.MB, bytesize.B, "SnowpipeStreaming.maxInsertRequestSizeBytes")

	tags := stats.Tags{
		"module":        "batch_router",
		"workspaceId":   destination.WorkspaceID,
		"destType":      destination.DestinationDefinition.Name,
		"destinationId": destination.ID,
	}
	m.stats.jobs.importing = statsFactory.NewTaggedStat("snowpipe_streaming_jobs", stats.CountType, lo.Assign(tags, stats.Tags{
		"status": "importing",
	}))
	m.stats.jobs.succeeded = statsFactory.NewTaggedStat("snowpipe_streaming_jobs", stats.CountType, lo.Assign(tags, stats.Tags{
		"status": "succeeded",
	}))
	m.stats.jobs.failed = statsFactory.NewTaggedStat("snowpipe_streaming_jobs", stats.CountType, lo.Assign(tags, stats.Tags{
		"status": "failed",
	}))
	m.stats.jobs.aborted = statsFactory.NewTaggedStat("snowpipe_streaming_jobs", stats.CountType, lo.Assign(tags, stats.Tags{
		"status": "aborted",
	}))

	m.stats.discards = statsFactory.NewTaggedStat("snowpipe_streaming_discards", stats.CountType, tags)
	m.stats.pollingInProgress = statsFactory.NewTaggedStat("snowpipe_streaming_polling_in_progress", stats.CountType, tags)
	m.stats.duplicateEventsInBatch = statsFactory.NewTaggedStat("snowpipe_streaming_duplicate_events", stats.CountType, lo.Assign(tags, stats.Tags{
		"reason": "batch",
	}))
	m.stats.duplicateEventsDueToOffset = statsFactory.NewTaggedStat("snowpipe_streaming_duplicate_events", stats.CountType, lo.Assign(tags, stats.Tags{
		"reason": "offset",
	}))

	if m.requestDoer == nil {
		m.requestDoer = m.retryableClient().StandardClient()
	}

	m.api = newApiAdapter(
		m.logger,
		statsFactory,
		snowpipeapi.New(m.appConfig, m.statsFactory, m.config.client.url, m.requestDoer),
		destination,
	)
	m.managerCreator = func(ctx context.Context, modelWarehouse whutils.ModelWarehouse, conf *config.Config, logger logger.Logger, statsFactory stats.Stats) (manager.Manager, error) {
		sf, err := manager.New(whutils.SnowpipeStreaming, conf, logger, statsFactory)
		if err != nil {
			return nil, fmt.Errorf("creating snowflake manager: %w", err)
		}
		sf.SetConnectionTimeout(whutils.GetConnectionTimeout(
			modelWarehouse.Type, modelWarehouse.Destination.ID,
		))
		err = sf.Setup(ctx, modelWarehouse, whutils.NewNoOpUploader())
		if err != nil {
			return nil, fmt.Errorf("setting up snowflake manager: %w", err)
		}
		return sf, nil
	}
	return m
}

func (m *Manager) retryableClient() *retryablehttp.Client {
	client := retryablehttp.NewClient()
	client.HTTPClient = &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives:   m.config.client.disableKeepAlives,
			MaxConnsPerHost:     m.config.client.maxHTTPConnections,
			MaxIdleConnsPerHost: m.config.client.maxHTTPIdleConnections,
			IdleConnTimeout:     m.config.client.maxIdleConnDuration,
		},
		Timeout: m.config.client.timeoutDuration,
	}
	client.Logger = nil
	client.RetryWaitMin = m.config.client.retryWaitMin
	client.RetryWaitMax = m.config.client.retryWaitMax
	client.RetryMax = m.config.client.retryMax
	return client
}

func (m *Manager) Now() time.Time {
	return m.now()
}

// Transform returns the job's line of the batch file, {"message":<payload>,"metadata":{"job_id":<job ID>}}, as
// [common.GetMarshalledData] does, but with the payload copied as stored rather than decoded and encoded again: that was
// most of the time a batch took to build. The payload's numbers, key order and escapes are therefore kept as they are.
// A payload that isn't a valid JSON object on one line takes [common.GetMarshalledData], which fails as before on what
// isn't an object.
func (m *Manager) Transform(job *jobsdb.JobT) (string, error) {
	payload := bytes.TrimSpace(job.EventPayload)
	if len(payload) == 0 || payload[0] != '{' || bytes.ContainsAny(payload, "\r\n") || !jsonrs.Valid(payload) {
		return common.GetMarshalledData(string(job.EventPayload), job.JobID)
	}
	const prefix, metadata, suffix = `{"message":`, `,"metadata":{"job_id":`, `}}`
	var line strings.Builder
	line.Grow(len(prefix) + len(payload) + len(metadata) + 20 + len(suffix))
	line.WriteString(prefix)
	line.Write(payload)
	line.WriteString(metadata)
	line.WriteString(strconv.FormatInt(job.JobID, 10))
	line.WriteString(suffix)
	return line.String(), nil
}

// Upload uploads data to the Snowpipe streaming destination.
// It reads events from the file, groups them by table, and sends them to Snowpipe.
// It returns the IDs of the importing and failed jobs.
// In case of failure, it aborts the jobs and returns the aborted job IDs.
func (m *Manager) Upload(_ context.Context, asyncDest *common.AsyncDestinationStruct) common.AsyncUploadOutput {
	m.logger.Infon("Uploading data to snowpipe streaming destination")

	// Don't use Manager context here: it may be cancelled while polling/upload is in flight.
	// Cancelling in-flight requests can leave final state unknown and trigger retries, causing duplicate events.
	// Use a background context; request-level timeouts on HTTP/SQL still bound execution.
	ctx := context.Background()

	var destConf destConfig
	err := destConf.Decode(asyncDest.Destination.Config)
	if err != nil {
		m.logger.Warnn("Failed to decode destination config",
			obskit.Error(err),
		)
		return m.abortJobs(asyncDest, fmt.Errorf("failed to decode destination config: %w", err).Error())
	}

	events, err := m.eventsFromFile(asyncDest.FileName, asyncDest.Count)
	if err != nil {
		m.logger.Warnn("Failed to read events from file",
			obskit.Error(err),
		)
		return m.abortJobs(asyncDest, fmt.Errorf("failed to read events from file: %w", err).Error())
	}
	m.logger.Infon("Read events from file",
		logger.NewIntField("events", int64(len(events))),
		logger.NewIntField("size", int64(asyncDest.Size)),
	)

	discardsChannel, err := m.initializeChannelWithSchema(ctx, asyncDest.Destination.ID, &destConf, discardsTable(), discardsSchema())
	if err != nil {
		m.logger.Warnn("Failed to prepare discards channel",
			logger.NewStringField("table", discardsTable()),
			obskit.Error(err),
		)

		if errors.Is(err, errAbort) {
			return m.abortJobs(asyncDest, fmt.Errorf("failed to prepare discards channel: %w", err).Error())
		}
		return m.failedJobs(asyncDest, fmt.Errorf("failed to prepare discards channel: %w", err).Error())
	}
	m.logger.Infon("Prepared discards channel")

	groupedEvents := lo.GroupBy(events, func(event *event) string {
		return event.Message.Metadata.Table
	})

	maxInsertRequestSizeBytes := m.config.maxInsertRequestSizeBytes.Load()
	includedGroupedEvents, overflowedEvents, oversizedEvents := splitEventsExceedingMaxInsertRequestSize(groupedEvents, maxInsertRequestSizeBytes)

	uploadInfos := lo.MapToSlice(includedGroupedEvents, func(tableName string, tableEvents []*event) *uploadInfo {
		jobIDs := jobIDsOf(tableEvents)
		latestJobID := lo.MaxBy(tableEvents, func(a, b *event) bool {
			return a.Metadata.JobID > b.Metadata.JobID
		})
		return &uploadInfo{
			tableName:              tableName,
			events:                 tableEvents,
			jobIDs:                 jobIDs,
			eventsSchema:           schemaFromEvents(tableEvents),
			discardChannelResponse: discardsChannel,
			latestJobID:            latestJobID.Metadata.JobID,
		}
	})
	slices.SortFunc(uploadInfos, func(a, b *uploadInfo) int {
		return int(a.latestJobID - b.latestJobID)
	})

	var (
		importingJobIDs, failedJobIDs []int64
		importInfos                   []*importInfo
		discardImportInfo             *importInfo
		failedReason                  string
		jobParameters                 = make(map[int64]json.RawMessage)
	)
	var (
		abortedJobIDs []int64
		abortReason   string
	)

	// Pre-fetch channel statuses for all cached channels in a single bulk call to avoid duplicate requests.
	channelCacheIDs := lo.FilterMap(uploadInfos, func(info *uploadInfo, _ int) (string, bool) {
		response, ok := m.channelCache.Load(info.tableName)
		if !ok {
			return "", false
		}
		return response.(*model.ChannelResponse).ChannelID, true
	})

	channelStatuses, _, err := m.getBulkStatus(ctx, channelCacheIDs)
	if err != nil {
		m.logger.Warnn("Failed to get bulk status", obskit.Error(err))
		return m.failedJobs(asyncDest, fmt.Errorf("failed to get bulk status: %w", err).Error())
	}

	for _, info := range uploadInfos {
		fields := []logger.Field{
			logger.NewStringField("table", info.tableName),
			logger.NewStringField("offset", strconv.FormatInt(info.latestJobID, 10)),
		}
		fields = append(fields, jobIDRangeFields(info.jobIDs)...)
		log := m.logger.Withn(fields...)

		imInfo, discardImInfo, err := m.sendEventsToSnowpipe(ctx, asyncDest.Destination.ID, &destConf, info, channelStatuses)
		if err != nil {
			log.Warnn("Failed to send events to Snowpipe", obskit.Error(err))

			switch {
			case errors.Is(err, errAbort):
				abortedJobIDs = append(abortedJobIDs, info.jobIDs...)
				if abortReason == "" {
					abortReason = err.Error()
				}
				continue
			}
			if failedReason == "" {
				failedReason = err.Error()
			}
			failedJobIDs = append(failedJobIDs, info.jobIDs...)
			continue
		}

		importingJobIDs = append(importingJobIDs, info.jobIDs...)
		importInfos = append(importInfos, imInfo)
		if params, err := jsonrs.Marshal(jobImportingParameters{Table: info.tableName}); err != nil {
			log.Warnn("Failed to marshal job importing parameters", obskit.Error(err))
		} else {
			for _, jobID := range info.jobIDs {
				jobParameters[jobID] = params
			}
		}

		if discardImInfo != nil && discardImportInfo == nil {
			discardImportInfo = discardImInfo
		} else if discardImInfo != nil {
			discardImportInfo.Count += discardImInfo.Count
			discardImportInfo.Offset = discardImInfo.Offset
		}
	}
	if discardImportInfo != nil {
		importInfos = append(importInfos, discardImportInfo)
	}
	if len(overflowedEvents) > 0 {
		failedJobIDs = append(failedJobIDs, jobIDsOf(overflowedEvents)...)
		// If failed reason is not set, set it to the default reason
		if failedReason == "" {
			failedReason = fmt.Sprintf("some events were not uploaded because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes)
		}
	}
	if len(oversizedEvents) > 0 {
		abortedJobIDs = append(abortedJobIDs, jobIDsOf(oversizedEvents)...)
		if abortReason == "" {
			abortReason = fmt.Sprintf("some events were aborted because they exceeded the max insert request size: %d bytes", maxInsertRequestSizeBytes)
		}
	}

	var importParameters json.RawMessage
	if len(importInfos) > 0 {
		importParameters, err = jsonrs.Marshal(common.ImportParameters{
			ImportId:    importInfos,
			ImportCount: len(importingJobIDs),
		})
		if err != nil {
			m.logger.Warnn("Failed to marshal import id",
				obskit.Error(err),
			)
			return m.abortJobs(asyncDest, fmt.Errorf("failed to marshal import id: %w", err).Error())
		}
	}

	var minJobID, maxJobID int64
	if len(events) > 0 {
		minJobID, maxJobID = events[0].Metadata.JobID, events[0].Metadata.JobID
		for _, event := range events[1:] {
			minJobID = min(minJobID, event.Metadata.JobID)
			maxJobID = max(maxJobID, event.Metadata.JobID)
		}
	}
	fields := []logger.Field{
		logger.NewIntField("tables", int64(len(groupedEvents))),
		logger.NewIntField("events", int64(len(events))),
		logger.NewIntField("importingJobs", int64(len(importingJobIDs))),
		logger.NewIntField("failedJobs", int64(len(failedJobIDs))),
		logger.NewIntField("abortedJobs", int64(len(abortedJobIDs))),
	}
	if len(events) > 0 {
		fields = append(fields, logger.NewIntField("minJobID", minJobID), logger.NewIntField("maxJobID", maxJobID))
	}
	m.logger.Infon("Uploaded data to snowpipe streaming destination", fields...)

	m.stats.jobs.importing.Count(len(importingJobIDs))
	m.stats.jobs.failed.Count(len(failedJobIDs))
	m.stats.jobs.aborted.Count(len(abortedJobIDs))

	return common.AsyncUploadOutput{
		ImportingJobIDs:        importingJobIDs,
		ImportingCount:         len(importingJobIDs),
		ImportingParameters:    importParameters,
		JobImportingParameters: jobParameters,
		FailedJobIDs:           failedJobIDs,
		FailedReason:           failedReason,
		FailedCount:            len(failedJobIDs),
		AbortJobIDs:            abortedJobIDs,
		AbortReason:            abortReason,
		AbortCount:             len(abortedJobIDs),
		DestinationID:          asyncDest.Destination.ID,
	}
}

func (m *Manager) eventsFromFile(fileName string, eventsCount int) ([]*event, error) {
	return m.readEvents(fileName, eventsCount, func(*os.File) (int, error) { return int(m.config.maxBufferCapacity.Load()), nil }, true)
}

// readEvents reads the batch file's events, one per line. maxLineBytes gives the longest line it can read: a longer one
// fails the whole read. measureData sets each event's MessageDataByteSize, which only the classic path uses.
func (m *Manager) readEvents(fileName string, eventsCount int, maxLineBytes func(*os.File) (int, error), measureData bool) ([]*event, error) {
	file, err := os.Open(fileName)
	if err != nil {
		return nil, fmt.Errorf("failed to open file %s: %w", fileName, err)
	}
	defer func() {
		_ = file.Close()
	}()
	maxLine, err := maxLineBytes(file)
	if err != nil {
		return nil, fmt.Errorf("sizing lines of file %s: %w", fileName, err)
	}

	events := make([]*event, 0, eventsCount)

	formattedTS := m.Now().Format(misc.RFC3339Milli)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(nil, maxLine)

	for scanner.Scan() {
		line := scanner.Bytes()

		var e event
		if err := jsonrs.Unmarshal(line, &e); err != nil {
			return nil, fmt.Errorf("failed to unmarshal event: %w", err)
		}
		isUUIDTimestampSet := e.setUUIDTimestamp(formattedTS)
		e.lineBytes = len(line)

		if measureData {
			e.MessageDataByteSize = int64(len(gjson.GetBytes(line, "message.data").Raw))
			if isUUIDTimestampSet {
				e.MessageDataByteSize += int64(len(formattedTS))
			}
		}

		events = append(events, &e)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error reading from file: %w", err)
	}
	return events, nil
}

// splitEventsExceedingMaxInsertRequestSize splits grouped events into included, overflowed, and oversized events
// based on the configured max insert request size.
// Events whose individual size exceeds the max are returned as oversized and skipped so processing can continue.
// Once the cumulative batch size would exceed the max, the current and all later non-oversized events for that table
// are overflowed to preserve job order on retry.
func splitEventsExceedingMaxInsertRequestSize(groupedEvents map[string][]*event, maxInsertRequestSizeBytes int64) (map[string][]*event, []*event, []*event) {
	includedGroupedEvents := make(map[string][]*event, len(groupedEvents))
	overflowedEvents := make([]*event, 0)
	oversizedEvents := make([]*event, 0)
	for tableName, tableEvents := range groupedEvents {
		// Only account for the insert rows payload size:
		// rows JSON = '[' + row1 + ',' + row2 + ... + ']'
		eventsSize := int64(2) // '[' + ']'
		kept := make([]*event, 0, len(tableEvents))
		for i, event := range tableEvents {
			eventSize := event.MessageDataByteSize
			if eventSize > maxInsertRequestSizeBytes {
				oversizedEvents = append(oversizedEvents, event)
				continue
			}
			if len(kept) > 0 {
				eventSize++ // ',' between rows
			}
			if eventsSize+eventSize > maxInsertRequestSizeBytes {
				for _, remaining := range tableEvents[i:] {
					if remaining.MessageDataByteSize > maxInsertRequestSizeBytes {
						oversizedEvents = append(oversizedEvents, remaining)
						continue
					}
					overflowedEvents = append(overflowedEvents, remaining)
				}
				break
			}
			eventsSize += eventSize
			kept = append(kept, event)
		}
		if len(kept) > 0 {
			includedGroupedEvents[tableName] = kept
		}
	}
	return includedGroupedEvents, overflowedEvents, oversizedEvents
}

// sendEventsToSnowpipe sends events to Snowpipe for the given table.
// It creates a channel for the table, inserts the events into the channel, and sends the discard events to the discards table.
// It returns the import info for the table and the discard import info if any.
// In case of failure, it deletes the channel.
func (m *Manager) sendEventsToSnowpipe(
	ctx context.Context,
	destinationID string,
	destConf *destConfig,
	info *uploadInfo,
	channelStatuses map[string]*model.StatusResponse,
) (*importInfo, *importInfo, error) {
	offset := strconv.FormatInt(info.latestJobID, 10)

	log := m.logger.Withn(
		logger.NewStringField("table", info.tableName),
		logger.NewIntField("events", int64(len(info.events))),
		logger.NewStringField("offset", offset),
	)
	log.Debugn("Sending events to Snowpipe")

	channelResponse, err := m.initializeChannelWithSchema(ctx, destinationID, destConf, info.tableName, info.eventsSchema)
	if err != nil {
		return nil, nil, fmt.Errorf("creating channel %s: %w", info.tableName, err)
	}
	log.Debugn("Prepared channel", logger.NewStringField("channelID", channelResponse.ChannelID))

	formattedTS := m.Now().Format(misc.RFC3339Milli)
	var discardInfos []discardInfo
	for _, tableEvent := range info.events {
		discardInfos = append(discardInfos, getDiscardedRecordsFromEvent(m.logger, tableEvent, channelResponse.SnowpipeSchema, info.tableName, formattedTS)...)
	}

	/*
		Discards table events are inserted before main table events.
		This is because if discards insert succeeds but main table insert fails,
		then on retry, duplicate records will occur in the discards table.
		But if events are inserted in the reverse order, then on retry,
		duplicate records will occur in the main table.
	*/
	var discardImInfo *importInfo
	if len(discardInfos) > 0 {
		log.Debugn("Inserting events into discards table", logger.NewIntField("count", int64(len(discardInfos))))
		discardImInfo, err = m.sendDiscardEventsToSnowpipe(ctx, offset, info.discardChannelResponse.ChannelID, discardInfos)
		if err != nil {
			return nil, nil, fmt.Errorf("sending discard events to Snowpipe: %w", err)
		}
	}

	var duplicateIDsInBatch, duplicateCountDueToOffset int
	if info.tableName != whutils.ToProviderCase(whutils.SnowpipeStreaming, whutils.UsersTable) {
		duplicateIDsInBatch = checkForDuplicateIDsInBatch(info.events)
		duplicateCountDueToOffset = m.checkForDuplicatesDueToOffset(ctx, channelResponse.ChannelID, info.events, channelStatuses)
	}

	insertReq := &model.InsertRequest{
		Rows: lo.Map(info.events, func(event *event, _ int) model.Row {
			return event.Message.Data
		}),
		Offset: offset,
	}
	channelID, err := m.insert(ctx, destinationID, destConf, info, insertReq, channelResponse.ChannelID)
	if err != nil {
		return nil, nil, fmt.Errorf("inserting events: %w", err)
	}

	if duplicateIDsInBatch > 0 {
		log.Warnn("Duplicate ids found in the events", logger.NewIntField("duplicateEvents", int64(duplicateIDsInBatch)), logger.NewStringField("reason", "batch"))
		m.stats.duplicateEventsInBatch.Count(duplicateIDsInBatch)
	}
	if duplicateCountDueToOffset > 0 {
		log.Warnn("Duplicate ids found in the events", logger.NewIntField("duplicateEvents", int64(duplicateCountDueToOffset)), logger.NewStringField("reason", "offset"))
		m.stats.duplicateEventsDueToOffset.Count(duplicateCountDueToOffset)
	}

	log.Debugn("Sent events to Snowpipe")

	imInfo := &importInfo{
		ChannelID: channelID,
		Offset:    offset,
		Table:     info.tableName,
		Count:     len(info.events),
	}
	return imInfo, discardImInfo, nil
}

func checkForDuplicateIDsInBatch(events []*event) (duplicateCount int) {
	idColumn := whutils.ToProviderCase(whutils.SnowpipeStreaming, "id")
	ids := lo.FilterMap(events, func(event *event, _ int) (any, bool) {
		id, ok := event.Message.Data[idColumn]
		if !ok {
			return nil, false
		}
		return id, true
	})

	duplicates := make(map[any]struct{})
	for _, id := range ids {
		if _, ok := duplicates[id]; ok {
			duplicateCount++
			continue
		}
		duplicates[id] = struct{}{}
	}
	return duplicateCount
}

// checkForDuplicatesDueToOffset checks for duplicate ids due to offset.
func (m *Manager) checkForDuplicatesDueToOffset(
	ctx context.Context,
	channelID string,
	events []*event,
	channelStatuses map[string]*model.StatusResponse,
) (duplicateCount int) {
	var (
		statusRes *model.StatusResponse
		err       error
	)

	statusRes, ok := channelStatuses[channelID]
	if !ok {
		// If channel status is not found in the cache, we need to get it from the Snowpipe.
		statusRes, err = m.getBulkStatusForChannel(ctx, channelID)
	}

	if err != nil {
		m.logger.Warnn("Failed to get status", obskit.Error(err))
		return duplicateCount
	}
	if !statusRes.Valid || !statusRes.Success {
		m.logger.Warnn("Invalid status response", logger.NewBoolField("valid", statusRes.Valid), logger.NewBoolField("success", statusRes.Success))
		return duplicateCount
	}

	latestCommittedOffset, err := convertToInt(statusRes.Offset)
	if err != nil {
		m.logger.Warnn("Failed to convert latest committed offset to int", obskit.Error(err))
		return duplicateCount
	}

	for _, event := range events {
		if event.Metadata.JobID < 0 {
			continue // Ignoring negative job ids due to migration
		}

		if event.Metadata.JobID <= latestCommittedOffset {
			duplicateCount++
		}
	}
	return duplicateCount
}

func (m *Manager) insert(ctx context.Context, destinationID string, destConf *destConfig, info *uploadInfo, insertReq *model.InsertRequest, channelID string) (string, error) {
	log := m.logger.Withn(
		logger.NewStringField("table", info.tableName),
		logger.NewStringField("offset", insertReq.Offset),
		logger.NewStringField("channelID", channelID),
	)
	deleteChannel := func(tableName, chID string) {
		if err := m.deleteChannel(ctx, tableName, chID); err != nil {
			log.Warnn("Failed to delete channel", obskit.Error(err))
		}
	}
	extractError := func(res *model.InsertResponse, tableName string) error {
		errorMessages := lo.Map(res.Errors, func(ie model.InsertError, _ int) string {
			return ie.Message
		})
		return fmt.Errorf("inserting data %s failed: %s %v", tableName, res.Code, errorMessages)
	}

	insertRes, err := m.api.Insert(ctx, channelID, insertReq)
	if err == nil {
		if !insertRes.Success {
			deleteChannel(info.tableName, channelID)
			return "", extractError(insertRes, info.tableName)
		}
		return channelID, nil
	}
	/*
		404 can happen in the case where the channel is cached in the rudder-server,
		but then the snowpipe service restarts making the channel id invalid.
		But we don't want to pre-emptively check for validity of the channel before every insert
		because such 404 errors are expected to be rare.
	*/
	if errors.Is(err, snowpipeapi.ErrChannelNotFound) {
		log.Infon("Channel not found, recreating channel")

		m.deleteChannelFromCache(info.tableName)

		recreatedChannel, recreateErr := m.initializeChannelWithSchema(ctx, destinationID, destConf, info.tableName, info.eventsSchema)
		if recreateErr != nil {
			return "", fmt.Errorf("re-creating channel %s: %w", info.tableName, recreateErr)
		}
		log.Infon("Recreated channel", logger.NewStringField("channelID", recreatedChannel.ChannelID))

		insertRes, insertErr := m.api.Insert(ctx, recreatedChannel.ChannelID, insertReq)
		defer func() {
			if insertErr != nil || !insertRes.Success {
				deleteChannel(info.tableName, recreatedChannel.ChannelID)
			}
		}()
		if insertErr != nil {
			return "", fmt.Errorf("inserting data %s: %w", info.tableName, insertErr)
		}
		if !insertRes.Success {
			return "", extractError(insertRes, info.tableName)
		}
		log.Infon("Inserted data into recreated channel")
		return recreatedChannel.ChannelID, nil
	}
	// For all other errors, clean up and return
	deleteChannel(info.tableName, channelID)
	return "", fmt.Errorf("inserting data %s: %w", info.tableName, err)
}

// schemaFromEvents builds a schema by iterating over events and merging their columns
// using a first-encountered type basis for each column.
func schemaFromEvents(events []*event) whutils.ModelTableSchema {
	columnsMap := make(whutils.ModelTableSchema)
	for _, e := range events {
		for col, typ := range e.Message.Metadata.Columns {
			if _, exists := columnsMap[col]; !exists {
				columnsMap[col] = typ
			}
		}
	}
	return columnsMap
}

func (m *Manager) abortJobs(asyncDest *common.AsyncDestinationStruct, abortReason string) common.AsyncUploadOutput {
	m.stats.jobs.aborted.Count(len(asyncDest.ImportingJobIDs))
	return common.AsyncUploadOutput{
		AbortJobIDs:   asyncDest.ImportingJobIDs,
		AbortCount:    len(asyncDest.ImportingJobIDs),
		AbortReason:   abortReason,
		DestinationID: asyncDest.Destination.ID,
	}
}

func (m *Manager) failedJobs(asyncDest *common.AsyncDestinationStruct, failedReason string) common.AsyncUploadOutput {
	m.stats.jobs.failed.Count(len(asyncDest.ImportingJobIDs))
	return common.AsyncUploadOutput{
		FailedJobIDs:  asyncDest.ImportingJobIDs,
		FailedCount:   len(asyncDest.ImportingJobIDs),
		FailedReason:  failedReason,
		DestinationID: asyncDest.Destination.ID,
	}
}

// Poll checks the status of multiple imports using the import ID from pollInput.
// For the once which have reached the terminal state (success or failure), it caches the import infos in polledImportInfoMap. Later if Poll is called again, it does not need to do the status check again.
// Once all the imports have reached the terminal state, if any imports have failed, it deletes the channels for those imports.
// It returns a PollStatusResponse indicating if any imports are still in progress or if any have failed or succeeded
func (m *Manager) Poll(_ context.Context, pollInput common.AsyncPoll) common.PollStatusResponse {
	m.logger.Infon("Polling started")

	// Don't use Manager context here: it may be cancelled while polling/upload is in flight.
	// Cancelling in-flight requests can leave final state unknown and trigger retries, causing duplicate events.
	// Use a background context; request-level timeouts on HTTP/SQL still bound execution.
	ctx := context.Background()

	var importInfos []*importInfo
	err := jsonrs.Unmarshal([]byte(pollInput.ImportId), &importInfos)
	if err != nil {
		m.logger.Errorn("Failed to unmarshal Snowpipe streaming import ID", obskit.Error(err))
		m.logPollSummary(nil, true)
		return common.PollStatusResponse{
			InProgress: false,
			StatusCode: http.StatusBadRequest,
			Complete:   true,
			HasFailed:  true,
			Error:      fmt.Errorf("failed to unmarshal import id: %w", err).Error(),
		}
	}

	inProgressInfos := m.provideInProgressImportInfos(ctx, importInfos)
	if len(inProgressInfos) > 0 {
		m.stats.pollingInProgress.Increment()

		// Check for stuck pipeline batch
		if m.pollingStartTime.IsZero() {
			m.pollingStartTime = m.Now()
			m.logPollSummary(importInfos, false)
			return common.PollStatusResponse{InProgress: true}
		}

		duration := m.Now().Sub(m.pollingStartTime)
		threshold := m.config.stuckPipelineThreshold.Load()

		// Fail events which are still in progress after the threshold
		if duration <= threshold {
			m.logPollSummary(importInfos, false)
			return common.PollStatusResponse{InProgress: true}
		}

		// The bulk-status endpoint can silently report a server-side broken channel as valid=true
		// (snowflake-ingest-java#1154), so a channel that looks in-progress here may actually be invalid.
		// Re-check each in-progress channel via the single-channel status endpoint, which surfaces the
		// failure. Channels confirmed invalid are recovered through the normal failed-import path without
		// raising the stuck-pipeline alert; genuinely stuck (or inconclusive) channels keep the alert.
		var stuckInfos []*importInfo
		for _, info := range inProgressInfos {
			if invalid := m.isChannelInvalidViaSingleStatus(ctx, info.ChannelID); invalid {
				m.logger.Warnn("Channel reported invalid at stuck threshold; recovering without stuck-pipeline alert",
					logger.NewStringField("channelId", info.ChannelID),
					logger.NewStringField("table", info.Table),
					logger.NewDurationField("duration", duration),
					logger.NewDurationField("threshold", threshold),
				)
				info.Failed = true
				info.Reason = "channel reported invalid by per-channel status check after threshold"
				m.polledImportInfoMap[info.ChannelID] = info
				continue
			}
			stuckInfos = append(stuckInfos, info)
		}

		if len(stuckInfos) > 0 {
			m.logger.Warnn("Stuck snowpipe pipeline detected",
				logger.NewDurationField("duration", duration),
				logger.NewDurationField("threshold", threshold),
				logger.NewIntField("stuckTables", int64(len(stuckInfos))),
			)
			for _, info := range stuckInfos {
				info.Failed = true
				info.Reason = fmt.Sprintf("events still in progress after threshold: %s > %s", duration, threshold)
				m.polledImportInfoMap[info.ChannelID] = info
			}
		}
	}

	updatedImportInfos := lo.Map(importInfos, func(item *importInfo, index int) *importInfo {
		return m.polledImportInfoMap[item.ChannelID]
	})
	failedImports := lo.Filter(updatedImportInfos, func(info *importInfo, index int) bool {
		return info.Failed
	})
	m.cleanupFailedImports(ctx, failedImports)
	m.updateJobStatistics(updatedImportInfos)
	response := m.buildPollStatusResponse(updatedImportInfos, failedImports)
	m.logPollSummary(importInfos, false)
	// Reset batch polling start time since all imports completed
	m.pollingStartTime = time.Time{}
	m.polledImportInfoMap = make(map[string]*importInfo)

	return response
}

// logPollSummary includes cached terminal results as well as imports checked during this call.
func (m *Manager) logPollSummary(importInfos []*importInfo, invalidImportID bool) {
	var committed, inProgress, failed int64
	var minTableOffset, maxTableOffset int64
	hasTableOffset := false
	for _, info := range importInfos {
		if info == nil {
			continue
		}
		offset, err := strconv.ParseInt(info.Offset, 10, 64)
		if err == nil {
			if !hasTableOffset {
				minTableOffset, maxTableOffset = offset, offset
				hasTableOffset = true
			} else {
				minTableOffset = min(minTableOffset, offset)
				maxTableOffset = max(maxTableOffset, offset)
			}
		}
		if cached, ok := m.polledImportInfoMap[info.ChannelID]; ok {
			if cached.Failed {
				failed++
			} else {
				committed++
			}
		} else {
			inProgress++
		}
	}
	fields := []logger.Field{
		logger.NewIntField("tables", int64(len(importInfos))),
		logger.NewIntField("committed", committed),
		logger.NewIntField("inProgress", inProgress),
		logger.NewIntField("failed", failed),
		logger.NewBoolField("invalidImportID", invalidImportID),
	}
	// An import contains only the latest jobsdb offset per table, not the first job ID in the batch.
	if hasTableOffset {
		fields = append(fields, logger.NewIntField("minTableOffset", minTableOffset), logger.NewIntField("maxTableOffset", maxTableOffset))
	}
	m.logger.Infon("Polled snowpipe streaming destination", fields...)
}

// provideInProgressImportInfos provides the import infos that are in progress.
// It also updates the polledImportInfoMap with the import infos when the import reaches the terminal state.
func (m *Manager) provideInProgressImportInfos(ctx context.Context, infos []*importInfo) []*importInfo {
	nonProcessedInfos := lo.Filter(infos, func(info *importInfo, _ int) bool {
		_, alreadyProcessed := m.polledImportInfoMap[info.ChannelID]
		return !alreadyProcessed
	})
	if len(nonProcessedInfos) == 0 {
		return nil
	}
	return m.getNonProcessedImportInfosWithBulkStatus(ctx, nonProcessedInfos)
}

func isInProgress(statusRes *model.StatusResponse, info *importInfo, log logger.Logger) (bool, error) {
	latestCommittedOffset, err := convertToInt(statusRes.Offset)
	if err != nil {
		return false, fmt.Errorf("failed to convert latestCommittedOffset to int: %w", err)
	}
	latestInsertedOffset, err := convertToInt(statusRes.LatestInsertedOffset)
	if err != nil {
		return false, fmt.Errorf("failed to convert latestInsertedOffset to int: %w", err)
	}
	expectedOffset, err := convertToInt(info.Offset)
	if err != nil {
		return false, fmt.Errorf("failed to convert expectedOffset to int: %w", err)
	}

	// Case 1: All events have been flushed - proceed to next batch
	if latestCommittedOffset == expectedOffset {
		log.Debugn("All events have been flushed successfully")
		return false, nil
	}

	// Case 2: Events lost - restart/error scenario
	if latestInsertedOffset < expectedOffset {
		log.Infon("Events lost due to Snowpipe restart or error")
		info.FailedJobIds = &failedJobIds{
			Start: latestCommittedOffset + 1,
			End:   expectedOffset,
		}
		return false, fmt.Errorf("events lost: latestCommittedOffset=%d, latestInsertedOffset=%d, expectedOffset=%d",
			latestCommittedOffset, latestInsertedOffset, expectedOffset)
	}

	// Case 3: Flushing in progress - continue polling
	if latestInsertedOffset > latestCommittedOffset {
		log.Debugn("Flushing in progress, continuing to poll")
		return true, nil
	}

	// Unexpected case - should not reach here based on the logic
	log.Warnn("Unexpected polling state encountered")
	return false, fmt.Errorf("unexpected polling state encountered, latestCommittedOffset=%d, latestInsertedOffset=%d, expectedOffset=%d",
		latestCommittedOffset, latestInsertedOffset, expectedOffset)
}

func (m *Manager) getBulkStatusForChannel(ctx context.Context, channelID string) (*model.StatusResponse, error) {
	statuses, notFound, err := m.getBulkStatus(ctx, []string{channelID})
	if err != nil {
		return nil, fmt.Errorf("failed to get bulk status for channel: %w", err)
	}
	if len(notFound) > 0 {
		return nil, fmt.Errorf("channel not found in bulk status response for channel: %s", channelID)
	}
	statusRes, ok := statuses[channelID]
	if !ok {
		return nil, fmt.Errorf("channel status not found in bulk status response for channel: %s", channelID)
	}
	return statusRes, nil
}

// isChannelInvalidViaSingleStatus re-checks a single channel through the per-channel status endpoint,
// which (unlike bulk status) surfaces server-side channel failures. It returns true only when the
// channel is positively confirmed invalid. On an inconclusive result (request error) it returns false
// so the caller falls back to stuck-pipeline handling (fail-safe: never suppress a genuine alert).
func (m *Manager) isChannelInvalidViaSingleStatus(ctx context.Context, channelID string) bool {
	statusRes, err := m.api.GetStatus(ctx, channelID)
	if err != nil {
		m.logger.Warnn("Failed to get single-channel status at stuck threshold; treating as stuck",
			logger.NewStringField("channelId", channelID),
			obskit.Error(err),
		)
		return false
	}
	return !statusRes.Valid || !statusRes.Success
}

func (m *Manager) getBulkStatus(ctx context.Context, channelIDs []string) (map[string]*model.StatusResponse, []string, error) {
	statuses := make(map[string]*model.StatusResponse)

	var notFound []string

	channelIDChunks := lo.Chunk(channelIDs, m.config.bulkStatusBatchSize.Load())
	for i := range channelIDChunks {
		channelIDChunk := channelIDChunks[i]
		bulkStatusRes, err := m.api.GetBulkStatus(ctx, channelIDChunk)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get bulk status: %w", err)
		}
		if !bulkStatusRes.Success {
			return nil, nil, fmt.Errorf("failed to get bulk status with success: %t", bulkStatusRes.Success)
		}
		maps.Copy(statuses, bulkStatusRes.Statuses)
		notFound = append(notFound, bulkStatusRes.NotFound...)
	}
	return statuses, notFound, nil
}

func (m *Manager) getNonProcessedImportInfosWithBulkStatus(ctx context.Context, infos []*importInfo) []*importInfo {
	channelIDs := lo.Map(infos, func(info *importInfo, _ int) string {
		return info.ChannelID
	})

	statuses, notFound, err := m.getBulkStatus(ctx, channelIDs)
	if err != nil {
		m.logger.Warnn("Failed to get bulk status", obskit.Error(err))
		return infos // In case of failure, we return all the import infos to be polled again
	}

	notFoundMap := lo.SliceToMap(notFound, func(channelID string) (string, struct{}) {
		return channelID, struct{}{}
	})

	var inProgressInfos []*importInfo

	for i := range infos {
		info := infos[i]
		info.FailedJobIds = nil
		info.Failed = false

		log := m.logger.Withn(
			logger.NewStringField("channelId", info.ChannelID),
			logger.NewStringField("expectedOffset", info.Offset),
			logger.NewStringField("table", info.Table),
		)
		log.Debugn("Resolving status response post bulk status")

		statusRes, resolveErr := m.resolveStatusResponsePostBulkStatus(ctx, info, statuses, notFoundMap)
		if resolveErr != nil {
			m.markImportInfoFailed(info, resolveErr.Error())
			continue
		}

		inProgress, statusErr := isInProgress(statusRes, info, log)
		if statusErr != nil {
			m.markImportInfoFailed(info, statusErr.Error())
			continue
		}
		if inProgress {
			inProgressInfos = append(inProgressInfos, info)
			continue
		}
		m.polledImportInfoMap[info.ChannelID] = info
	}

	return inProgressInfos
}

func (m *Manager) resolveStatusResponsePostBulkStatus(
	ctx context.Context,
	info *importInfo,
	statuses map[string]*model.StatusResponse,
	notFoundMap map[string]struct{},
) (*model.StatusResponse, error) {
	if _, exists := notFoundMap[info.ChannelID]; exists {
		return m.handleChannelRecoveryPostBulkStatus(ctx, info, false)
	}

	statusRes, ok := statuses[info.ChannelID]
	if !ok {
		return nil, fmt.Errorf("channel not found in bulk status: %s", info.ChannelID)
	}
	if !statusRes.Valid {
		return m.handleChannelRecoveryPostBulkStatus(ctx, info, true)
	}
	if !statusRes.Success {
		return nil, fmt.Errorf("failed to get status with success: %t", statusRes.Success)
	}
	return statusRes, nil
}

func (m *Manager) markImportInfoFailed(info *importInfo, reason string) {
	info.Failed = true
	info.Reason = reason
	m.polledImportInfoMap[info.ChannelID] = info
}

func (m *Manager) handleChannelRecoveryPostBulkStatus(ctx context.Context, info *importInfo, deleteChannel bool) (*model.StatusResponse, error) {
	log := m.logger.Withn(
		logger.NewStringField("channelId", info.ChannelID),
		logger.NewStringField("expectedOffset", info.Offset),
		logger.NewStringField("table", info.Table),
		logger.NewStringField("deleteChannel", strconv.FormatBool(deleteChannel)),
	)
	log.Infon("Handling channel recovery post bulk status")

	if deleteChannel {
		// Delete the channel from the cache and the Snowpipe as it is invalid
		if err := m.deleteChannel(ctx, info.Table, info.ChannelID); err != nil {
			log.Warnn("Failed to delete channel", logger.NewStringField("table", info.Table), logger.NewStringField("channelID", info.ChannelID), obskit.Error(err))
		}
	}

	var destConf destConfig
	if decodeErr := destConf.Decode(m.destination.Config); decodeErr != nil {
		return nil, fmt.Errorf("failed to decode destination config during channel recreation: %w", decodeErr)
	}

	req := buildCreateChannelRequest(m.destination.ID, m.config.instanceID, &destConf, info.Table)
	recreatedChannel, recreateErr := m.api.CreateChannel(ctx, req)
	if recreateErr != nil {
		return nil, fmt.Errorf("recreating channel: %w", recreateErr)
	}
	if !recreatedChannel.Success {
		// Don't cache a failed response: it has no channel ID and no schema. The next upload creates the
		// channel afresh, recreating the table or schema if they are missing.
		return nil, fmt.Errorf("recreating channel with code %s, message: %s and error: %s", recreatedChannel.Code, recreatedChannel.SnowflakeAPIMessage, recreatedChannel.Error)
	}
	m.channelCache.Store(info.Table, recreatedChannel)

	log.Infon("Recreated channel for polling post bulk status", logger.NewStringField("channelID", recreatedChannel.ChannelID))

	statuses, notFound, err := m.getBulkStatus(ctx, []string{recreatedChannel.ChannelID})
	if err != nil {
		return nil, fmt.Errorf("getting status after channel recreation: %w", err)
	}
	if len(notFound) > 0 {
		return nil, fmt.Errorf("channel not found after recreation: %s", strings.Join(notFound, ","))
	}

	recreatedStatusRes, ok := statuses[recreatedChannel.ChannelID]
	if !ok {
		return nil, fmt.Errorf("channel not found after recreation: %s", recreatedChannel.ChannelID)
	}

	log.Infon("Polled import info after recreation post bulk status",
		logger.NewBoolField("success", recreatedStatusRes.Success),
		logger.NewStringField("latestCommittedOffset", recreatedStatusRes.Offset),
		logger.NewStringField("latestInsertedOffset", recreatedStatusRes.LatestInsertedOffset),
		logger.NewBoolField("valid", recreatedStatusRes.Valid),
	)

	if !recreatedStatusRes.Valid || !recreatedStatusRes.Success {
		return nil, fmt.Errorf("invalid status response after recreation with valid: %t, success: %t", recreatedStatusRes.Valid, recreatedStatusRes.Success)
	}

	return recreatedStatusRes, nil
}

func convertToInt(a string) (int64, error) {
	if a == "" {
		// Using math.MinInt64 instead of 0 to avoid skipping events
		// with negative job ids in case of downscaling of nodes
		return math.MinInt64, nil
	}
	ai, err := strconv.ParseInt(a, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("failed to convert a to int: %w", err)
	}
	return ai, nil
}

func jobIDRangeFields(jobIDs []int64) []logger.Field {
	if len(jobIDs) == 0 {
		return nil
	}

	minJobID := jobIDs[0]
	maxJobID := jobIDs[0]
	for _, jobID := range jobIDs[1:] {
		if jobID < minJobID {
			minJobID = jobID
		}
		if jobID > maxJobID {
			maxJobID = jobID
		}
	}

	return []logger.Field{
		logger.NewIntField("minJobID", minJobID),
		logger.NewIntField("maxJobID", maxJobID),
	}
}

func (m *Manager) cleanupFailedImports(ctx context.Context, failedInfos []*importInfo) {
	for _, info := range failedInfos {
		m.logger.Warnn("Failed to poll channel offset",
			logger.NewStringField("channelId", info.ChannelID),
			logger.NewStringField("offset", info.Offset),
			logger.NewStringField("table", info.Table),
			logger.NewStringField("reason", info.Reason),
		)

		if err := m.deleteChannel(ctx, info.Table, info.ChannelID); err != nil {
			m.logger.Warnn("Failed to delete channel",
				logger.NewStringField("channelId", info.ChannelID),
				logger.NewStringField("offset", info.Offset),
				logger.NewStringField("table", info.Table),
				obskit.Error(err),
			)
		}
	}
}

func (m *Manager) updateJobStatistics(importInfos []*importInfo) {
	var successfulCount, failedCount int

	for _, info := range importInfos {
		if info.Failed {
			failedCount += info.Count
		} else {
			successfulCount += info.Count
		}
	}
	m.stats.jobs.failed.Count(failedCount)
	m.stats.jobs.succeeded.Count(successfulCount)
}

func (m *Manager) buildPollStatusResponse(importInfos, failedImports []*importInfo) common.PollStatusResponse {
	response := common.PollStatusResponse{
		InProgress: false,
		StatusCode: http.StatusOK,
		Complete:   true,
	}

	if len(failedImports) > 0 {
		response.HasFailed = true
		response.FailedJobParameters = stringify.Any(importInfos)
	} else {
		response.HasFailed = false
		response.HasWarning = false
	}
	return response
}

// GetUploadStats returns the status of the uploads for the snowpipe streaming destination.
// It returns the status of the uploads for the given job IDs.
// If any of the uploads have failed, it returns the reason for the failure.
func (m *Manager) GetUploadStats(input common.GetUploadStatsInput) common.GetUploadStatsResponse {
	m.logger.Infon("Getting import stats for snowpipe streaming destination")

	var importInfos []*importInfo
	err := jsonrs.Unmarshal([]byte(input.FailedJobParameters), &importInfos)
	if err != nil {
		m.logger.Warnn("Failed to unmarshal failed job parameters",
			obskit.Error(err),
		)
		return common.GetUploadStatsResponse{
			StatusCode: http.StatusBadRequest,
			Error:      fmt.Errorf("failed to unmarshal failed job urls: %w", err).Error(),
		}
	}

	imports := newJobImports(importInfos)
	var (
		succeededJobIDs  []int64
		failedJobIDs     []int64
		failedJobReasons = make(map[int64]string)
	)
	for _, job := range input.ImportingList {
		table := jobTable(job)
		info := imports.of(table, job.JobID)
		switch {
		case info == nil:
			// Never the case for the imports of a batch, whose importing jobs each belong to one: retried rather than
			// left importing.
			m.logger.Warnn("Failing a job that belongs to none of the batch's imports",
				logger.NewIntField("jobId", job.JobID),
				logger.NewStringField("table", table),
			)
			failedJobIDs = append(failedJobIDs, job.JobID)
			failedJobReasons[job.JobID] = errNoImport
		case !info.Failed:
			succeededJobIDs = append(succeededJobIDs, job.JobID)
		case info.FailedJobIds == nil || (job.JobID >= info.FailedJobIds.Start && job.JobID <= info.FailedJobIds.End):
			failedJobIDs = append(failedJobIDs, job.JobID)
			failedJobReasons[job.JobID] = info.Reason
		default:
			succeededJobIDs = append(succeededJobIDs, job.JobID)
		}
	}
	return common.GetUploadStatsResponse{
		StatusCode: http.StatusOK,
		Metadata: common.EventStatMeta{
			FailedKeys:    failedJobIDs,
			FailedReasons: failedJobReasons,
			SucceededKeys: succeededJobIDs,
		},
	}
}

// errNoImport is the reason a job is failed when it belongs to none of its batch's imports.
const errNoImport = "the job belongs to none of the batch's imports"

// jobImports finds the import of each job of a batch, by the job's table and job ID.
//
// A table has one import per channel it was sent on: on the high-performance path, one per lane, each holding a
// contiguous range of the table's job IDs, from [importInfo.FirstOffset] to [importInfo.Offset]. A job belongs to the
// import of its table whose range holds its ID. An import without a first offset (the classic path's, and the
// high-performance path's before it recorded one) is its table's only import, and holds all of the table's jobs.
type jobImports map[string][]*importInfo // by table

func newJobImports(infos []*importInfo) jobImports {
	byTable := make(jobImports)
	for _, info := range infos {
		byTable[info.Table] = append(byTable[info.Table], info)
	}
	return byTable
}

// of returns the import of the job of the given table and job ID, nil if none.
func (j jobImports) of(table string, jobID int64) *importInfo {
	var whole *importInfo // the table's import without a range; the last one, as when they were kept by table
	for _, info := range j[table] {
		if info.FirstOffset == "" {
			whole = info
			continue
		}
		first, err := strconv.ParseInt(info.FirstOffset, 10, 64)
		if err != nil {
			continue
		}
		last, err := strconv.ParseInt(info.Offset, 10, 64)
		if err != nil {
			continue
		}
		if jobID >= first && jobID <= last {
			return info
		}
	}
	return whole
}

func buildCreateChannelRequest(destinationID, partition string, destConf *destConfig, tableName string) *model.CreateChannelRequest {
	return &model.CreateChannelRequest{
		RudderIdentifier: destinationID,
		Partition:        partition,
		AccountConfig: model.AccountConfig{
			Account:              destConf.Account,
			User:                 destConf.User,
			Role:                 destConf.Role,
			PrivateKey:           whutils.FormatPemContent(destConf.PrivateKey),
			PrivateKeyPassphrase: destConf.PrivateKeyPassphrase,
		},
		TableConfig: model.TableConfig{
			Database:      destConf.Database,
			Schema:        destConf.Namespace,
			Table:         tableName,
			EnableIceberg: destConf.EnableIceberg,
		},
	}
}
