package batchrouter

import (
	"context"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
	"golang.org/x/sync/errgroup"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/jsonrs"
	"github.com/rudderlabs/rudder-go-kit/logger"
	"github.com/rudderlabs/rudder-go-kit/stats"
	kitsync "github.com/rudderlabs/rudder-go-kit/sync"
	obskit "github.com/rudderlabs/rudder-observability-kit/go/labels"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/jobsdb"
	asynccommon "github.com/rudderlabs/rudder-server/router/batchrouter/asyncdestinationmanager/common"
	"github.com/rudderlabs/rudder-server/router/batchrouter/isolation"
	"github.com/rudderlabs/rudder-server/router/rterror"
	routerutils "github.com/rudderlabs/rudder-server/router/utils"
	destinationdebugger "github.com/rudderlabs/rudder-server/services/debugger/destination"
	"github.com/rudderlabs/rudder-server/services/diagnostics"
	oauthv2 "github.com/rudderlabs/rudder-server/services/oauth/v2"
	"github.com/rudderlabs/rudder-server/services/rsources"
	"github.com/rudderlabs/rudder-server/services/transientsource"
	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
	"github.com/rudderlabs/rudder-server/utils/timeutil"
	"github.com/rudderlabs/rudder-server/utils/types"
	"github.com/rudderlabs/rudder-server/utils/workerpool"
	"github.com/rudderlabs/rudder-server/warehouse/client"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

const module = "batch_router"

type asyncManagerFactory func(
	*config.Config,
	logger.Logger,
	stats.Stats,
	*backendconfig.DestinationT,
	backendconfig.BackendConfig,
	oauthv2.SecretVersionProvider,
) (asynccommon.AsyncDestinationManager, error)

type Handle struct {
	destType string
	// dependencies

	conf                 *config.Config
	logger               logger.Logger
	netHandle            *http.Client
	jobsDB               jobsdb.JobsDB
	reporting            types.Reporting
	backendConfig        backendconfig.BackendConfig
	fileManagerFactory   filemanager.Factory
	transientSources     transientsource.Service
	rsourcesService      rsources.JobService
	rsourcesSyncSettings rsources.SyncSettingDelegate
	warehouseClient      *client.Warehouse
	debugger             destinationdebugger.DestinationDebugger
	Diagnostics          diagnostics.DiagnosticsI
	adaptiveLimit        func(int64) int64
	isolationStrategy    isolation.Strategy
	now                  func() time.Time
	asyncManagerFactory  asyncManagerFactory
	secretVersions       secretVersions

	// configuration

	maxEventsInABatch            int
	maxPayloadSizeInBytes        int
	maxFailedCountForJob         config.ValueLoader[int]
	maxFailedCountForSourcesJob  config.ValueLoader[int]
	asyncUploadTimeout           config.ValueLoader[time.Duration]
	asyncUploadWorkerTimeout     config.ValueLoader[time.Duration]
	invalidManagerRetryInterval  config.ValueLoader[time.Duration]
	retryTimeWindow              config.ValueLoader[time.Duration]
	sourcesRetryTimeWindow       config.ValueLoader[time.Duration]
	schemaGenerationWorkers      config.ValueLoader[int]
	reportingEnabled             bool
	jobQueryBatchSize            config.ValueLoader[int]
	pollStatusLoopSleep          config.ValueLoader[time.Duration]
	payloadLimit                 config.ValueLoader[int64]
	jobsDBCommandTimeout         config.ValueLoader[time.Duration]
	jobdDBQueryRequestTimeout    config.ValueLoader[time.Duration]
	jobdDBMaxRetries             config.ValueLoader[int]
	minIdleSleep                 config.ValueLoader[time.Duration]
	uploadFreq                   config.ValueLoader[time.Duration]
	pingFrequency                config.ValueLoader[time.Duration]
	disableEgress                bool
	warehouseServiceMaxRetryTime config.ValueLoader[time.Duration]
	transformerURL               string
	datePrefixOverride           config.ValueLoader[string]
	customDatePrefix             config.ValueLoader[string]
	maxImportingQueryIterations  config.ValueLoader[int]
	writeImportIDRefs            config.ValueLoader[bool]

	drainer routerutils.Drainer

	// state

	backgroundGroup  *errgroup.Group
	backgroundCtx    context.Context
	backgroundCancel context.CancelFunc
	backgroundWait   func() error

	backendConfigInitializedOnce sync.Once
	backendConfigInitialized     chan bool

	configSubscriberMu       sync.RWMutex                                   // protects the following fields
	destinationsMap          map[string]*routerutils.DestinationWithSources // destinationID -> destination
	connectionWHNamespaceMap map[string]string                              // connectionIdentifier -> warehouseConnectionIdentifier(+namepsace)
	uploadIntervalMap        map[string]time.Duration
	asyncDestinations        map[string]*asyncDestination // destinationID -> destination, used by async workers only

	encounteredMergeRuleMapMu sync.Mutex
	encounteredMergeRuleMap   map[string]map[string]bool

	limiter struct {
		read        kitsync.Limiter
		upload      kitsync.Limiter
		asyncUpload kitsync.Limiter // uploads of async workers at the same time
		asyncPoll   kitsync.Limiter // polls of async workers at the same time
	}

	batchRequestsMetricMu sync.RWMutex
	batchRequestsMetric   []batchRequestMetric

	warehouseServiceFailedTimeMu sync.RWMutex
	warehouseServiceFailedTime   time.Time

	dateFormatProvider *storageDateFormatProvider

	diagnosisTicker          *time.Ticker
	uploadedRawDataJobsCache map[string]map[string]bool

	asyncDestinationStruct map[string]*asynccommon.AsyncDestinationStruct

	// asyncWorkerEnabled is true when each destination of this async type is served by its own async worker, which
	// fetches, uploads and polls its own batches. The upload and poll loops don't run then.
	asyncWorkerEnabled bool
	asyncCalls         *asyncCallTracker

	asyncGetImportingIterations stats.Measurement
}

// mainLoop is responsible for pinging the workers periodically for every active partition
func (brt *Handle) mainLoop(ctx context.Context) {
	if brt.now == nil {
		brt.now = timeutil.Now
	}

	newWorkerFn := func(partition string) workerpool.Worker { return newWorker(partition, brt.logger, brt) }
	if brt.asyncWorkerEnabled {
		newWorkerFn = brt.asyncWorkerSupplier(ctx)
	}
	pool := workerpool.New(ctx, newWorkerFn, brt.logger)
	defer pool.Shutdown()
	pingFrequency := time.Duration(0)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(pingFrequency):
			for _, partition := range brt.activePartitions(ctx) {
				pool.PingWorker(partition)
			}
			pingFrequency = brt.pingFrequency.Load()
		}
	}
}

// activePartitions returns the list of active partitions, depending on the active isolation strategy
func (brt *Handle) activePartitions(ctx context.Context) []string {
	statTags := map[string]string{"destType": brt.destType}
	defer stats.Default.NewTaggedStat("brt_active_partitions_time", stats.TimerType, statTags).RecordDuration()()
	keys, err := brt.isolationStrategy.ActivePartitions(ctx, brt.jobsDB)
	if err != nil && ctx.Err() == nil {
		panic(err)
	}
	stats.Default.NewTaggedStat("brt_active_partitions", stats.GaugeType, statTags).Gauge(len(keys))
	return keys
}

// getWorkerJobs returns the list of jobs for a given partition. Jobs are grouped by destination
func (brt *Handle) getWorkerJobs(partition string) (workerJobs []*DestinationJobs) {
	if brt.skipFetchingJobs(partition) {
		return workerJobs
	}

	defer brt.limiter.read.Begin("")()

	brt.configSubscriberMu.RLock()
	destinationsMap := brt.destinationsMap
	brt.configSubscriberMu.RUnlock()
	var jobs []*jobsdb.JobT

	var firstJob *jobsdb.JobT
	var lastJob *jobsdb.JobT

	brtQueryStat := stats.Default.NewTaggedStat("batch_router.jobsdb_query_time", stats.TimerType, stats.Tags{"function": "getJobs", "destType": brt.destType, "partition": partition})
	queryStart := time.Now()
	queryParams := jobsdb.GetQueryParams{
		CustomValFilters: []string{brt.destType},
		JobsLimit:        brt.jobQueryBatchSize.Load(),
		PayloadSizeLimit: brt.adaptiveLimit(brt.payloadLimit.Load()),
	}
	brt.isolationStrategy.AugmentQueryParams(partition, &queryParams)

	for query := true; query; { // keep trying to get jobs while no jobs are returned because ds limits are being reached
		toProcess, err := misc.QueryWithRetriesAndNotify(context.Background(), brt.jobdDBQueryRequestTimeout.Load(), brt.jobdDBMaxRetries.Load(), func(ctx context.Context) (jobsdb.JobsResult, error) {
			return brt.jobsDB.GetJobs(ctx, []string{jobsdb.Failed.State, jobsdb.Unprocessed.State}, queryParams)
		}, brt.sendQueryRetryStats)
		if err != nil {
			brt.logger.Errorn("BRT: Error while reading from DB", obskit.DestinationType(brt.destType), obskit.Error(err))
			panic(err)
		}
		jobs = toProcess.Jobs
		query = len(jobs) == 0 && toProcess.DSLimitsReached
	}

	brtQueryStat.Since(queryStart)
	sort.Slice(jobs, func(i, j int) bool {
		return jobs[i].JobID < jobs[j].JobID
	})
	if len(jobs) > 0 {
		firstJob = jobs[0]
		lastJob = jobs[len(jobs)-1]
	}
	brt.pipelineDelayStats(partition, firstJob, lastJob)
	jobsByDesID := lo.GroupBy(jobs, func(job *jobsdb.JobT) string {
		return gjson.GetBytes(job.Parameters, "destination_id").String()
	})
	for destID, destJobs := range jobsByDesID {
		if batchDest, ok := destinationsMap[destID]; ok {
			workerJobs = append(workerJobs, &DestinationJobs{destWithSources: *batchDest, jobs: destJobs})
		} else {
			brt.logger.Errorn("BRT: Destination not found in destinationsMap", obskit.DestinationType(brt.destType), obskit.DestinationID(destID))
		}
	}

	return workerJobs
}

// upload the given batch of jobs to the given object storage provider
func (brt *Handle) upload(provider string, batchJobs *BatchedJobs, isWarehouse bool) UploadResult {
	if brt.disableEgress {
		return UploadResult{Error: rterror.ErrDisabledEgress}
	}

	var localTmpDirName string
	if isWarehouse {
		localTmpDirName = fmt.Sprintf(`/%s/`, misc.RudderWarehouseStagingUploads)
	} else {
		localTmpDirName = fmt.Sprintf(`/%s/`, misc.RudderRawDataDestinationLogs)
	}

	uuid := uuid.New()
	brt.logger.Debugn("BRT: Starting logging to", logger.NewStringField("provider", provider))

	tmpDirPath, err := misc.GetTmpDir()
	if err != nil {
		panic(err)
	}
	gzipFilePath := filepath.Join(
		tmpDirPath,
		localTmpDirName,
		fmt.Sprintf(
			"%v.%v.%v.json.gz",
			time.Now().Unix(),
			batchJobs.Connection.Source.ID,
			uuid,
		),
	)

	err = os.MkdirAll(filepath.Dir(gzipFilePath), os.ModePerm)
	if err != nil {
		panic(err)
	}
	gzWriter, err := misc.CreateGZ(gzipFilePath)
	if err != nil {
		panic(err)
	}

	var dedupedIDMergeRuleJobs int
	eventsFound := false
	connIdentifier := connectionIdentifier(*batchJobs.Connection)
	brt.configSubscriberMu.RLock()
	warehouseConnIdentifier := brt.connectionWHNamespaceMap[connIdentifier]
	brt.configSubscriberMu.RUnlock()
	var totalBytes int
	bytesPerTable := make(map[string]int64)

	for _, job := range batchJobs.Jobs {
		// do not add to staging file if the event is a rudder_identity_merge_rules record
		// and has been previously added to it
		if isWarehouse && warehouseutils.IDResolutionEnabled() && gjson.GetBytes(job.EventPayload, "metadata.isMergeRule").Bool() {
			mergeProp1 := gjson.GetBytes(job.EventPayload, "metadata.mergePropOne").String()
			mergeProp2 := gjson.GetBytes(job.EventPayload, "metadata.mergePropTwo").String()
			ruleIdentifier := fmt.Sprintf(`%s::%s`, mergeProp1, mergeProp2)
			brt.encounteredMergeRuleMapMu.Lock()
			if _, ok := brt.encounteredMergeRuleMap[warehouseConnIdentifier]; !ok {
				brt.encounteredMergeRuleMap[warehouseConnIdentifier] = make(map[string]bool)
			}
			if _, ok := brt.encounteredMergeRuleMap[warehouseConnIdentifier][ruleIdentifier]; ok {
				brt.encounteredMergeRuleMapMu.Unlock()
				dedupedIDMergeRuleJobs++
				continue
			}
			brt.encounteredMergeRuleMap[warehouseConnIdentifier][ruleIdentifier] = true
			brt.encounteredMergeRuleMapMu.Unlock()
		}

		eventID := gjson.GetBytes(job.EventPayload, "messageId").String()
		var ok bool
		interruptedEventsMap, isDestInterrupted := brt.uploadedRawDataJobsCache[batchJobs.Connection.Destination.ID]
		if isDestInterrupted {
			if _, ok = interruptedEventsMap[eventID]; !ok {
				eventsFound = true
				line := string(job.EventPayload) + "\n"
				totalBytes += len(line)
				if isWarehouse {
					tableName := gjson.GetBytes(job.EventPayload, "metadata.table").String()
					bytesPerTable[tableName] += int64(len(line))
				}
				_ = gzWriter.WriteGZ(line)
			}
		} else {
			eventsFound = true
			line := string(job.EventPayload) + "\n"
			totalBytes += len(line)
			if isWarehouse {
				tableName := gjson.GetBytes(job.EventPayload, "metadata.table").String()
				bytesPerTable[tableName] += int64(len(line))
			}
			_ = gzWriter.WriteGZ(line)
		}
	}
	_ = gzWriter.CloseGZ()
	if !eventsFound {
		brt.logger.Infon("BRT: No events in this batch for upload. Events are either de-deuplicated or skipped", logger.NewStringField("provider", provider))
		return UploadResult{
			LocalFilePaths: []string{gzipFilePath},
		}
	}
	// assumes events from warehouse have receivedAt in metadata
	var firstEventAt, lastEventAt string
	if isWarehouse {
		firstEventAtStr := gjson.GetBytes(batchJobs.Jobs[0].EventPayload, "metadata.receivedAt").String()
		lastEventAtStr := gjson.GetBytes(batchJobs.Jobs[len(batchJobs.Jobs)-1].EventPayload, "metadata.receivedAt").String()

		// received_at set in rudder-server has timezone component
		// whereas first_event_at column in wh_staging_files is of type 'timestamp without time zone'
		// convert it to UTC before saving to wh_staging_files
		firstEventAtWithTimeZone, err := time.Parse(misc.RFC3339Milli, firstEventAtStr)
		if err != nil {
			brt.logger.Errorn("BRT: Unable to parse receivedAt in RFC3339Milli format from eventPayload", logger.NewStringField("firstEventAt", firstEventAtStr), obskit.Error(err))
		}
		lastEventAtWithTimeZone, err := time.Parse(misc.RFC3339Milli, lastEventAtStr)
		if err != nil {
			brt.logger.Errorn("BRT: Unable to parse receivedAt in RFC3339Milli format from eventPayload", logger.NewStringField("lastEventAt", lastEventAtStr), obskit.Error(err))
		}

		firstEventAt = firstEventAtWithTimeZone.UTC().Format(time.RFC3339)
		lastEventAt = lastEventAtWithTimeZone.UTC().Format(time.RFC3339)
	} else {
		firstEventAt = gjson.GetBytes(batchJobs.Jobs[0].EventPayload, "receivedAt").String()
		lastEventAt = gjson.GetBytes(batchJobs.Jobs[len(batchJobs.Jobs)-1].EventPayload, "receivedAt").String()
	}

	brt.logger.Debugn("BRT: Logged to local file", logger.NewStringField("gzipFilePath", gzipFilePath))
	useRudderStorage := isWarehouse && misc.IsConfiguredToUseRudderObjectStorage(batchJobs.Connection.Destination.Config)
	if err := testconfig.CheckDestinationStorage(brt.conf, stats.Default, &batchJobs.Connection.Destination, provider, useRudderStorage); err != nil {
		return UploadResult{
			Error:          err,
			LocalFilePaths: []string{gzipFilePath},
		}
	}
	dialer, err := privateip.NewFileManagerDialer(brt.conf, provider)
	if err != nil {
		return UploadResult{
			Error:          err,
			LocalFilePaths: []string{gzipFilePath},
		}
	}
	uploader, err := brt.fileManagerFactory(&filemanager.Settings{
		Provider: provider,
		Config: misc.GetObjectStorageConfig(misc.ObjectStorageOptsT{
			Provider:         provider,
			Config:           batchJobs.Connection.Destination.Config,
			UseRudderStorage: useRudderStorage,
			WorkspaceID:      batchJobs.Connection.Destination.WorkspaceID,
		}),
		Conf:   brt.conf,
		Dialer: dialer,
	})
	if err != nil {
		return UploadResult{
			Error:          err,
			LocalFilePaths: []string{gzipFilePath},
		}
	}

	outputFile, err := os.Open(gzipFilePath)
	if err != nil {
		panic(err)
	}

	brt.logger.Debugn("BRT: Starting upload to", logger.NewStringField("provider", provider))
	var folderName string
	if isWarehouse {
		folderName = config.GetStringVar("rudder-warehouse-staging-logs", "WAREHOUSE_STAGING_BUCKET_FOLDER_NAME")
	} else {
		folderName = config.GetStringVar("rudder-logs", "DESTINATION_BUCKET_FOLDER_NAME")
	}

	workspaceID := batchJobs.Connection.Destination.WorkspaceID
	destinationID := batchJobs.Connection.Destination.ID

	datePrefixLayout := brt.resolveDatePrefixOverride(workspaceID, destinationID)
	if datePrefixLayout == "" {
		dateFormat, _ := brt.dateFormatProvider.GetFormat(brt.logger, uploader, batchJobs.Connection, folderName)
		datePrefixLayout = dateFormat
	}

	customTimezone := brt.conf.GetStringVar("", "BatchRouter.customTimezone."+workspaceID)

	now := brt.now()
	if customTimezone != "" {
		loc, err := time.LoadLocation(customTimezone)
		if err != nil {
			brt.logger.Errorn(
				"Error loading custom timezone",
				obskit.Error(err),
				obskit.WorkspaceID(workspaceID),
				logger.NewStringField("customTimezone", customTimezone),
			)
		}
		now = now.In(loc)
	}

	brt.logger.Debugn("BRT: Date prefix layout", logger.NewStringField("datePrefixLayout", datePrefixLayout))
	switch datePrefixLayout {
	case "MM-DD-YYYY": // used to be earlier default
		datePrefixLayout = now.Format("01-02-2006")
	default:
		datePrefixLayout = now.Format("2006-01-02")
	}

	keyPrefixes := []string{folderName, batchJobs.Connection.Source.ID, brt.customDatePrefix.Load() + datePrefixLayout}

	_, fileName := filepath.Split(gzipFilePath)
	var (
		opID      int64
		opPayload stdjson.RawMessage
	)
	if !isWarehouse {
		opPayload, _ = jsonrs.Marshal(&ObjectStorageDefinition{
			Config:          batchJobs.Connection.Destination.Config,
			Key:             strings.Join(append(keyPrefixes, fileName), "/"),
			Provider:        provider,
			DestinationID:   batchJobs.Connection.Destination.ID,
			DestinationType: batchJobs.Connection.Destination.DestinationDefinition.Name,
		})
		opID, err = brt.jobsDB.JournalMarkStart(jobsdb.RawDataDestUploadOperation, opPayload)
		if err != nil {
			panic(fmt.Errorf("BRT: Error marking start of upload operation in journal: %v", err))
		}
	}

	startTime := time.Now()
	uploadOutput, err := uploader.Upload(context.TODO(), outputFile, keyPrefixes...)
	uploadSuccess := err == nil
	brtUploadTimeStat := stats.Default.NewTaggedStat("brt_upload_time", stats.TimerType, map[string]string{
		"success":     strconv.FormatBool(uploadSuccess),
		"destType":    brt.destType,
		"destination": batchJobs.Connection.Destination.ID,
	})
	brtUploadTimeStat.Since(startTime)

	if err != nil {
		brt.logger.Errorn("BRT: Error uploading to", logger.NewStringField("provider", provider), obskit.Error(err))
		return UploadResult{
			Error:          err,
			JournalOpID:    opID,
			LocalFilePaths: []string{gzipFilePath},
		}
	}

	return UploadResult{
		Config:           batchJobs.Connection.Destination.Config,
		Key:              uploadOutput.ObjectName,
		FileLocation:     uploadOutput.Location,
		LocalFilePaths:   []string{gzipFilePath},
		JournalOpID:      opID,
		FirstEventAt:     firstEventAt,
		LastEventAt:      lastEventAt,
		TotalEvents:      len(batchJobs.Jobs) - dedupedIDMergeRuleJobs,
		TotalBytes:       totalBytes,
		BytesPerTable:    bytesPerTable,
		UseRudderStorage: useRudderStorage,
	}
}

func (brt *Handle) resolveDatePrefixOverride(workspaceID, destinationID string) string {
	prefixOverride := "BatchRouter.datePrefixOverride"
	if override := brt.conf.GetStringVar("", fmt.Sprintf("%s.%s.%s", prefixOverride, workspaceID, destinationID)); override != "" {
		return override
	}
	if override := brt.conf.GetStringVar("", fmt.Sprintf("%s.%s", prefixOverride, workspaceID)); override != "" {
		return override
	}
	return brt.datePrefixOverride.Load()
}

// pingWarehouse notifies the warehouse about a new data upload (staging files)
func (brt *Handle) pingWarehouse(ctx context.Context, batchJobs *BatchedJobs, output UploadResult) (err error) {
	schemaMap := brt.generateSchemaMap(batchJobs)
	var sampleParameters routerutils.JobParameters
	err = jsonrs.Unmarshal(batchJobs.Jobs[0].Parameters, &sampleParameters)
	if err != nil {
		brt.logger.Errorn("Unmarshal of job parameters failed in postToWarehouse function", logger.NewStringField("parameters", string(batchJobs.Jobs[0].Parameters)))
	}

	payload := client.StagingFile{
		WorkspaceID:           batchJobs.Jobs[0].WorkspaceId,
		Schema:                schemaMap,
		SourceID:              batchJobs.Connection.Source.ID,
		DestinationID:         batchJobs.Connection.Destination.ID,
		Location:              output.Key,
		FirstEventAt:          output.FirstEventAt,
		LastEventAt:           output.LastEventAt,
		TotalEvents:           output.TotalEvents,
		TotalBytes:            output.TotalBytes,
		BytesPerTable:         output.BytesPerTable,
		UseRudderStorage:      output.UseRudderStorage,
		SourceTaskRunID:       sampleParameters.SourceTaskRunID,
		SourceJobID:           sampleParameters.SourceJobID,
		SourceJobRunID:        sampleParameters.SourceJobRunID,
		DestinationRevisionID: batchJobs.Connection.Destination.RevisionID,
		ServerInstanceID:      brt.conf.GetStringVar("", "INSTANCE_ID"),
	}

	if slices.Contains(warehouseutils.TimeWindowDestinations, brt.destType) {
		payload.TimeWindow = batchJobs.TimeWindow
	}

	err = brt.warehouseClient.Process(ctx, payload)
	if err != nil {
		brt.logger.Errorn("BRT: Failed to route staging file", obskit.Error(err))
		return err
	}
	brt.logger.Infon("BRT: Routed successfully staging file URL to warehouse service")
	return err
}

func (brt *Handle) generateSchemaMap(batchJobs *BatchedJobs) map[string]map[string]string {
	// First group jobs by table name
	jobsByTable := make(map[string][]*jobsdb.JobT)
	metaDataByJob := make(map[int64]map[string]gjson.Result)
	for _, job := range batchJobs.Jobs {
		metadata := gjson.GetBytes(job.EventPayload, "metadata").Map()
		tableName := metadata["table"].String()
		if tableName == "" {
			continue
		}
		jobsByTable[tableName] = append(jobsByTable[tableName], job)
		metaDataByJob[job.JobID] = metadata
	}

	g := errgroup.Group{}
	g.SetLimit(brt.schemaGenerationWorkers.Load())
	finalSchema := make(map[string]map[string]string, len(jobsByTable))
	var finalSchemaMu sync.Mutex
	// Process each table's jobs in parallel
	for tableName, jobs := range jobsByTable {
		g.Go(func() error {
			// Process all jobs for this table
			tableSchema := make(map[string]string)
			for _, job := range jobs {
				metadata := metaDataByJob[job.JobID]
				columns := metadata["columns"].Map()
				for columnName, columnType := range columns {
					if existingType, ok := tableSchema[columnName]; !ok {
						tableSchema[columnName] = columnType.String()
					} else if columnType.String() == "text" && existingType == "string" {
						tableSchema[columnName] = columnType.String()
					}
				}
			}
			finalSchemaMu.Lock()
			finalSchema[tableName] = tableSchema
			finalSchemaMu.Unlock()
			return nil
		})
	}
	_ = g.Wait()

	return finalSchema
}

// updateJobStatus updates the statuses for the provided batch of jobs in jobsDB
func (brt *Handle) updateJobStatus(batchJobs *BatchedJobs, isWarehouse bool, errOccurred error, notifyWarehouseErr bool) {
	var (
		batchJobState string
		errorResp     []byte
	)
	var batchReqMetric batchRequestMetric
	if errOccurred != nil {
		switch {
		case errors.Is(errOccurred, rterror.ErrDisabledEgress):
			brt.logger.Debugn("BRT: Outgoing traffic disabled", obskit.SourceID(batchJobs.Connection.Source.ID), logger.NewStringField("date", time.Now().Format("01-02-2006")))
			batchJobState = jobsdb.Succeeded.State
			errorResp = fmt.Appendf(nil, `{"success":"%s"}`, errOccurred.Error()) // skipcq: GO-R4002
		case errors.Is(errOccurred, filemanager.ErrInvalidServiceProvider), errors.Is(errOccurred, testconfig.ErrBlocked), errors.Is(errOccurred, privateip.ErrDenied):
			brt.logger.Warnn("BRT: Destination error", logger.NewStringField("destinationDisplayName", batchJobs.Connection.Destination.DestinationDefinition.DisplayName), obskit.Error(errOccurred), obskit.DestinationID(batchJobs.Connection.Destination.ID), logger.NewStringField("date", time.Now().Format("01-02-2006")))
			batchJobState = jobsdb.Aborted.State
			errorResp, _ = jsonrs.Marshal(struct {
				Reason string `json:"reason"`
			}{Reason: errOccurred.Error()})
		default:
			brt.logger.Errorn("BRT: Error uploading to object storage", obskit.Error(errOccurred), obskit.SourceID(batchJobs.Connection.Source.ID))
			if batchJobs.JobState != "" {
				batchJobState = batchJobs.JobState
			} else {
				batchJobState = jobsdb.Failed.State
			}
			errorResp, _ = jsonrs.Marshal(ErrorResponse{Error: errOccurred.Error()})
			batchReqMetric.batchRequestFailed = 1
			// We keep track of number of failed attempts in case of failure and number of events uploaded in case of success in stats
		}
	} else {
		brt.logger.Debugn("BRT: Uploaded to object storage", obskit.SourceID(batchJobs.Connection.Source.ID), logger.NewStringField("date", time.Now().Format("01-02-2006")))
		batchJobState = jobsdb.Succeeded.State
		errorResp = []byte(`{"success":"OK"}`)
		batchReqMetric.batchRequestSuccess = 1
	}
	brt.trackRequestMetrics(batchReqMetric)

	var statusList []*jobsdb.JobStatusT

	// warehouseServiceFailedSince is captured under the same lock that sets it, and the
	// abort check below uses this local copy rather than re-reading the field. The field is
	// shared by every destination of this destType, and any warehouse batch that is not a
	// ping failure zeroes it, so a concurrent success could otherwise reset it between the
	// write and the read - leaving the check to compare against the zero time.Time, which is
	// ~2000 years in the past and trivially exceeds any retry window.
	var warehouseServiceFailedSince time.Time
	if isWarehouse && notifyWarehouseErr {
		brt.warehouseServiceFailedTimeMu.Lock()
		if brt.warehouseServiceFailedTime.IsZero() {
			brt.warehouseServiceFailedTime = time.Now()
		}
		warehouseServiceFailedSince = brt.warehouseServiceFailedTime
		brt.warehouseServiceFailedTimeMu.Unlock()
	} else if isWarehouse {
		brt.warehouseServiceFailedTimeMu.Lock()
		brt.warehouseServiceFailedTime = time.Time{}
		brt.warehouseServiceFailedTimeMu.Unlock()
	}

	var err error
	reportMetrics := make([]*types.PUReportedMetric, 0)
	connectionDetailsMap := make(map[string]*types.ConnectionDetails)
	statusDetailsMap := make(map[string]*types.StatusDetail)
	jobStateCounts := make(map[string]int)
	jobIDConnectionDetailsMap := make(map[int64]jobsdb.ConnectionID)
	for _, job := range batchJobs.Jobs {
		jobState := batchJobState

		firstAttemptedAt := getFirstAttemptAtFromErrorResponse(job.LastJobStatus.ErrorResponse)
		if enhancedErrorResp, err := sjson.SetBytes(errorResp, "firstAttemptedAt", firstAttemptedAt.Format(misc.RFC3339Milli)); err == nil {
			errorResp = enhancedErrorResp
		}

		var parameters routerutils.JobParameters
		err = jsonrs.Unmarshal(job.Parameters, &parameters)
		if err != nil {
			brt.logger.Errorn("Unmarshal of job parameters failed", logger.NewStringField("parameters", string(job.Parameters)))
		}

		var failedMessage *types.FailedMessage
		var errorCode string
		switch jobState {
		case jobsdb.Failed.State:
			if !notifyWarehouseErr && brt.retryLimitReached(&job.LastJobStatus) {
				job.Parameters = misc.UpdateJSONWithNewKeyVal(job.Parameters, "stage", "batch_router")
				job.Parameters = misc.UpdateJSONWithNewKeyVal(job.Parameters, "reason", errOccurred.Error())
				failedMessage = &types.FailedMessage{MessageID: parameters.MessageID, ReceivedAt: parameters.ParseReceivedAtTime()}
				jobState = jobsdb.Aborted.State
				errorCode = routerutils.DRAIN_ERROR_CODE
			}
			if notifyWarehouseErr && isWarehouse {
				// change job state to abort state after warehouse service is continuously failing more than warehouseServiceMaxRetryTimeinHr time
				if brt.warehouseServiceRetryLimitReached(warehouseServiceFailedSince) {
					job.Parameters = misc.UpdateJSONWithNewKeyVal(job.Parameters, "stage", "batch_router")
					job.Parameters = misc.UpdateJSONWithNewKeyVal(job.Parameters, "reason", errOccurred.Error())
					failedMessage = &types.FailedMessage{MessageID: parameters.MessageID, ReceivedAt: parameters.ParseReceivedAtTime()}
					jobState = jobsdb.Aborted.State
					errorCode = routerutils.DRAIN_ERROR_CODE
				}
			}
		case jobsdb.Aborted.State:
			job.Parameters = misc.UpdateJSONWithNewKeyVal(job.Parameters, "stage", "batch_router")
			job.Parameters = misc.UpdateJSONWithNewKeyVal(job.Parameters, "reason", errOccurred.Error())
			failedMessage = &types.FailedMessage{MessageID: parameters.MessageID, ReceivedAt: parameters.ParseReceivedAtTime()}
		}
		attemptNum := job.LastJobStatus.AttemptNum + 1
		jobIDConnectionDetailsMap[job.JobID] = jobsdb.ConnectionID{
			SourceID:      parameters.SourceID,
			DestinationID: parameters.DestinationID,
		}
		status := jobsdb.JobStatusT{
			JobID:         job.JobID,
			AttemptNum:    attemptNum,
			JobState:      jobState,
			ExecTime:      time.Now(),
			RetryTime:     time.Now(),
			ErrorCode:     errorCode,
			ErrorResponse: errorResp,
			Parameters:    []byte(`{}`),
			JobParameters: job.Parameters,
			WorkspaceId:   job.WorkspaceId,
			PartitionID:   job.PartitionID,
			CustomVal:     job.CustomVal,
		}
		statusList = append(statusList, &status)
		jobStateCounts[jobState] = jobStateCounts[jobState] + 1

		// REPORTING - START
		if brt.reporting != nil && brt.reportingEnabled {
			// Update metrics maps
			errorCode := getBRTErrorCode(jobState, status.ErrorCode)
			var cd *types.ConnectionDetails
			key := parameters.SourceID + ":" + parameters.DestinationID + ":" + parameters.SourceJobRunID + ":" + jobState + ":" + strconv.Itoa(errorCode) + ":" + parameters.EventName + ":" + parameters.EventType
			if _, ok := connectionDetailsMap[key]; !ok {
				cd = &types.ConnectionDetails{
					SourceID:                parameters.SourceID,
					DestinationID:           parameters.DestinationID,
					SourceTaskRunID:         parameters.SourceTaskRunID,
					SourceJobID:             parameters.SourceJobID,
					SourceJobRunID:          parameters.SourceJobRunID,
					SourceDefinitionID:      parameters.SourceDefinitionID,
					DestinationDefinitionID: parameters.DestinationDefinitionID,
					SourceCategory:          parameters.SourceCategory,
				}
				connectionDetailsMap[key] = cd
			}
			sd, ok := statusDetailsMap[key]
			if !ok {
				sampleEvent := job.EventPayload
				if brt.transientSources.Apply(parameters.SourceID) {
					sampleEvent = nil
				}
				sd = &types.StatusDetail{
					Status:         jobState,
					StatusCode:     errorCode,
					SampleResponse: string(errorResp),
					SampleEvent:    sampleEvent,
					EventName:      parameters.EventName,
					EventType:      parameters.EventType,
				}
				statusDetailsMap[key] = sd
			}
			if status.JobState == jobsdb.Failed.State && status.AttemptNum == 1 {
				sd.Count++
			}
			if status.JobState != jobsdb.Failed.State {
				sd.Count++
				if failedMessage != nil {
					sd.FailedMessages = append(sd.FailedMessages, failedMessage)
				}
			}
		}
		// REPORTING - END
	}

	// tracking batch router errors
	if diagnostics.EnableDestinationFailuresMetric {
		if batchJobState == jobsdb.Failed.State {
			brt.Diagnostics.Track(diagnostics.BatchRouterFailed, map[string]any{
				diagnostics.BatchRouterDestination: brt.destType,
				diagnostics.ErrorResponse:          string(errorResp),
			})
		}
	}

	// REPORTING - START
	if brt.reporting != nil && brt.reportingEnabled {
		types.AssertSameKeys(connectionDetailsMap, statusDetailsMap)
		terminalPU := true
		if isWarehouse {
			terminalPU = false
		}
		for k, cd := range connectionDetailsMap {
			m := &types.PUReportedMetric{
				ConnectionDetails: *cd,
				PUDetails:         *types.CreatePUDetails(types.BATCH_ROUTER, terminalPU, false),
				StatusDetail:      statusDetailsMap[k],
			}
			if m.StatusDetail.Count != 0 {
				reportMetrics = append(reportMetrics, m)
			}
		}
	}
	// REPORTING - END

	// Mark the status of the jobs
	err = misc.RetryWithNotify(context.Background(), brt.jobsDBCommandTimeout.Load(), brt.jobdDBMaxRetries.Load(), func(ctx context.Context) error {
		return brt.jobsDB.WithUpdateSafeTx(ctx, func(tx jobsdb.UpdateSafeTx) error {
			err = brt.jobsDB.UpdateJobStatusInTx(ctx, tx, statusList)
			if err != nil {
				brt.logger.Errorn("[Batch Router] Error occurred while updating jobs statuses. Panicking", obskit.DestinationType(brt.destType), obskit.Error(err))
				return err
			}

			// rsources stats
			err = brt.updateRudderSourcesStats(ctx, tx, batchJobs.Jobs, statusList)
			if err != nil {
				return err
			}

			if brt.reporting != nil && brt.reportingEnabled {
				if err = brt.reporting.Report(ctx, reportMetrics, tx.Tx()); err != nil {
					return fmt.Errorf("reporting metrics: %w", err)
				}
			}
			return nil
		})
	}, brt.sendRetryUpdateStats)
	if err != nil {
		panic(err)
	}
	routerutils.UpdateProcessedEventsMetrics(stats.Default, module, brt.destType, statusList, jobIDConnectionDetailsMap)
	sendDestStatusStats(batchJobs.Connection, jobStateCounts, brt.destType, isWarehouse)
}

// uploadInterval calculates the upload interval for the destination
func (brt *Handle) uploadInterval(destinationConfig map[string]any) time.Duration {
	uploadInterval, ok := destinationConfig["uploadInterval"]
	if !ok {
		brt.logger.Debugn("BRT: uploadInterval not found in destination config, falling back to default", logger.NewDurationField("asyncUploadTimeout", brt.asyncUploadTimeout.Load()))
		return brt.asyncUploadTimeout.Load()
	}
	dur, ok := uploadInterval.(string)
	if !ok {
		brt.logger.Warnn("BRT: not found string type uploadInterval, falling back to default", logger.NewDurationField("asyncUploadTimeout", brt.asyncUploadTimeout.Load()))
		return brt.asyncUploadTimeout.Load()
	}
	parsedTime, err := strconv.ParseInt(dur, 10, 64)
	if err != nil {
		brt.logger.Warnn("BRT: Couldn't parseint uploadInterval, falling back to default", logger.NewDurationField("asyncUploadTimeout", brt.asyncUploadTimeout.Load()))
		return brt.asyncUploadTimeout.Load()
	}
	return time.Duration(parsedTime * int64(time.Minute))
}

// skipFetchingJobs returns true if the destination type is async and the there are still jobs in [importing] state for this destination type
func (brt *Handle) skipFetchingJobs(partition string) bool {
	if asynccommon.IsAsyncDestination(brt.destType) {
		importingList, err := brt.getImportingJobs(
			context.Background(),
			func(gqp *jobsdb.GetQueryParams) { brt.isolationStrategy.AugmentQueryParams(partition, gqp) },
			1,
		)
		if err != nil {
			brt.logger.Errorn("BRT: Failed to get importing jobs", obskit.DestinationType(brt.destType), obskit.Error(err))
			panic(err)
		}
		return len(importingList.Jobs) != 0
	}
	return false
}

// splitBatchJobsOnTimeWindow splits the batchJobs based on a timeWindow if the destination requires so, otherwise a single entry is returned using the zero value as key
func (brt *Handle) splitBatchJobsOnTimeWindow(batchJobs BatchedJobs) map[time.Time]*BatchedJobs {
	splitBatches := map[time.Time]*BatchedJobs{}
	if !slices.Contains(warehouseutils.TimeWindowDestinations, brt.destType) {
		// return only one batchJob if the destination type is not time window destinations
		splitBatches[time.Time{}] = &batchJobs
		return splitBatches
	}

	// split batchJobs based on timeWindow
	for _, job := range batchJobs.Jobs {
		// ignore error as receivedAt will always be in the expected format
		receivedAtStr := gjson.Get(string(job.EventPayload), "metadata.receivedAt").String()
		receivedAt, err := time.Parse(time.RFC3339, receivedAtStr)
		if err != nil {
			brt.logger.Errorn("Invalid value for receivedAt", logger.NewStringField("receivedAt", receivedAtStr), obskit.Error(err))
			panic(err)
		}
		timeWindow := warehouseutils.GetTimeWindow(receivedAt)

		// create batchJob for timeWindow if it does not exist
		if _, ok := splitBatches[timeWindow]; !ok {
			splitBatches[timeWindow] = &BatchedJobs{
				Jobs:       make([]*jobsdb.JobT, 0),
				Connection: batchJobs.Connection,
				TimeWindow: timeWindow,
			}
		}

		splitBatches[timeWindow].Jobs = append(splitBatches[timeWindow].Jobs, job)
	}
	return splitBatches
}

// warehouseServiceRetryLimitReached reports whether the warehouse service has been failing
// for longer than warehouseServiceMaxRetryTime, and the jobs waiting on it should therefore be
// aborted rather than retried.
//
// failedSince is the moment the current run of warehouse-service failures started, captured by
// the caller under warehouseServiceFailedTimeMu. A zero failedSince means no failure start was
// recorded, which must never abort: the zero time.Time is year 1, so comparing it against any
// retry window would discard jobs on their first attempt.
func (brt *Handle) warehouseServiceRetryLimitReached(failedSince time.Time) bool {
	if failedSince.IsZero() {
		return false
	}
	return time.Since(failedSince) > brt.warehouseServiceMaxRetryTime.Load()
}

func (brt *Handle) retryLimitReached(status *jobsdb.JobStatusT) bool {
	firstAttemptedAtTime := getFirstAttemptAtFromErrorResponse(status.ErrorResponse)

	maxFailedCountForJob := brt.maxFailedCountForJob.Load()
	retryTimeWindow := brt.retryTimeWindow.Load()

	if gjson.GetBytes(status.JobParameters, "source_job_run_id").Str != "" {
		maxFailedCountForJob = brt.maxFailedCountForSourcesJob.Load()
		retryTimeWindow = brt.sourcesRetryTimeWindow.Load()
	}

	return time.Since(firstAttemptedAtTime) > retryTimeWindow &&
		status.AttemptNum >= maxFailedCountForJob // retry time window exceeded
}
