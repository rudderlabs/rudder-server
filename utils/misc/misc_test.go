package misc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/iancoleman/strcase"
	"github.com/spaolacci/murmur3"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/config"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/utils/timeutil"
)

func initMisc() {
	config.Reset()
	logger.Reset()
	Init()
}

func TestMisc(t *testing.T) {
	initMisc()
	t.Cleanup(config.Reset)
	config.Set("RUDDER_TMPDIR", t.TempDir())

	tmpDirPath, err := GetTmpDir()
	require.NoError(t, err)

	t.Run("Remove Empty Folder Paths", func(t *testing.T) {
		createFile := func(t *testing.T, path, targetDir string) {
			t.Helper()
			dirPath := filepath.Dir(path)

			err := os.MkdirAll(dirPath, os.ModePerm)
			require.NoError(t, err)

			var file *os.File
			file, err = os.Create(path)
			require.NoError(t, err)

			fileExists, err := FileExists(path)
			require.NoError(t, err)
			require.True(t, fileExists)

			folderExists, err := FolderExists(targetDir)
			require.NoError(t, err)
			require.True(t, folderExists)
			_ = file.Close()
		}
		onPostFileCreation := func(t *testing.T, sourceFile, targetDir string) {
			t.Helper()
			RemoveFilePaths(sourceFile)

			empty, err := FolderExists(targetDir)
			require.NoError(t, err)
			require.True(t, empty)
		}

		t.Run("Rudder Async Destination Logs", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderAsyncDestinationLogs)
			uuid := uuid.New()

			// /tmp/rudder-async-destination-logs/SourceID.28da0aa8-f47d-422c-9cc8-f19d14ff158c.txt
			// /tmp/rudder-async-destination-logs/
			sourceFile := fmt.Sprintf("%v%v.txt",
				tmpDirPath+localTmpDirName,
				fmt.Sprintf("%v.%v", "SourceID", uuid.String()),
			)
			targetDir := fmt.Sprintf("%v",
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Archives for Warehouse", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderArchives)
			pathPrefix := strcase.ToKebab("wh_staging_files")

			// /tmp/rudder-archives/wh-staging-files.SourceID.DestinationId.UploadId.1640923547.json.gz
			// /tmp/rudder-archives/
			sourceFile := fmt.Sprintf(`%v%v.%v.%v.%v.%v.json.gz`,
				tmpDirPath+localTmpDirName,
				pathPrefix,
				"SourceID",
				"DestinationId",
				"UploadId",
				timeutil.Now().Unix(),
			)
			targetDir := fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Archives for Archiver", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderArchives)
			pathPrefix := strcase.ToKebab("wh_staging_files")

			// /tmp/rudder-archives/wh-staging-files.MinID.MaxID.1640923547.json.gz
			// /tmp/rudder-archives/
			sourceFile := fmt.Sprintf(`%v%v.%v.%v.%v.json.gz`,
				tmpDirPath+localTmpDirName,
				pathPrefix,
				"MinID",
				"MaxID",
				timeutil.Now().Unix(),
			)
			targetDir := fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Warehouse Staging Uploads", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderWarehouseStagingUploads)
			uuid := uuid.New()

			// /tmp/rudder-warehouse-staging-uploads/1640923547.SourceId.abe7383c-1bb9-4b23-9f51-2e08280cbb71.json.gz
			// /tmp/rudder-warehouse-staging-uploads/
			sourceFile := fmt.Sprintf(`%v%v.json.gz`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf("%v.%v.%v", time.Now().Unix(), "SourceId", uuid.String()),
			)
			targetDir := fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Raw Data Destination Logs", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderRawDataDestinationLogs)
			uuid := uuid.New()

			// /tmp/rudder-raw-data-destination-logs/1640923547.SourceId.d481fbd8-df3a-4eed-b691-2381b260ca28.json.gz
			// /tmp/rudder-raw-data-destination-logs/
			sourceFile := fmt.Sprintf(`%v%v.json.gz`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf("%v.%v.%v", time.Now().Unix(), "SourceId", uuid.String()),
			)
			targetDir := fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Warehouse Load Upload Tmp", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderWarehouseLoadUploadsTmp)

			// /tmp/rudder-warehouse-load-uploads-tmp/DestinationName_DestinationId_1640923547/rudderstack-events/rudder-warehouse-staging-logs/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-load-uploads-tmp/
			sourceFile := fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s_%d/`, "DestinationName", "DestinationId", time.Now().Unix()),
				"rudderstack-events/rudder-warehouse-staging-logs/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)
			targetDir := fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-warehouse-load-uploads-tmp/DestinationName_DestinationId_1640923547/rudder-warehouse-staging-logs/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-load-uploads-tmp/
			sourceFile = fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s_%d/`, "DestinationName", "DestinationId", time.Now().Unix()),
				"rudder-warehouse-staging-logs/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)
			targetDir = fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-warehouse-load-uploads-tmp/DestinationName_DestinationId_1640923547/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-load-uploads-tmp/
			sourceFile = fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s_%d/`, "DestinationName", "DestinationId", time.Now().Unix()),
				"20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)
			targetDir = fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-warehouse-load-uploads-tmp/DestinationName_DestinationId_1640923547/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-load-uploads-tmp/
			sourceFile = fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s_%d/`, "DestinationName", "DestinationId", time.Now().Unix()),
				"2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)
			targetDir = fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-warehouse-load-uploads-tmp/DestinationName_DestinationId_1640923547/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-load-uploads-tmp/
			sourceFile = fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s_%d/`, "DestinationName", "DestinationId", time.Now().Unix()),
				"1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)
			targetDir = fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Identity Merge Rules Tmp", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderIdentityMergeRulesTmp)
			uuid := uuid.New()

			// /tmp/rudder-identity-merge-rules-tmp/DestinationName_DestinationId/UploadId/71a855c2-0535-43d1-9f00-556ecc971cc7.csv.gz
			// /tmp/rudder-identity-merge-rules-tmp/DestinationName_DestinationId/
			sourceFile := fmt.Sprintf(`%v%v%v.csv.gz`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/%v/`, "DestinationName", "DestinationId", "UploadId"),
				uuid.String(),
			)

			targetDir := fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationName", "DestinationId"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-identity-merge-rules-tmp/DestinationName_DestinationId/71a855c2-0535-43d1-9f00-556ecc971cc7.csv.gz
			// /tmp/rudder-identity-merge-rules-tmp/DestinationName_DestinationId/
			sourceFile = fmt.Sprintf(`%v%v%v.csv.gz`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationName", "DestinationId"),
				uuid.String(),
			)

			targetDir = fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationName", "DestinationId"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Identity Mappings Tmp", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderIdentityMappingsTmp)
			uuid := uuid.New()

			// /tmp/rudder-identity-mappings-tmp/DestinationName_DestinationId/UploadId/b012ad98-1cde-4d27-a415-cdb84021180c.csv.gz
			// /tmp/rudder-identity-mappings-tmp/DestinationName_DestinationId/
			sourceFile := fmt.Sprintf(`%v%v%v.csv.gz`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/%v/`, "DestinationName", "DestinationId", "UploadId"),
				uuid.String(),
			)

			targetDir := fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationName", "DestinationId"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-identity-mappings-tmp/DestinationName_DestinationId/b012ad98-1cde-4d27-a415-cdb84021180c.csv.gz
			// /tmp/rudder-identity-mappings-tmp/DestinationName_DestinationId/
			sourceFile = fmt.Sprintf(`%v%v%v.csv.gz`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationName", "DestinationId"),
				uuid.String(),
			)

			targetDir = fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationName", "DestinationId"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Redshift Manifests", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderRedshiftManifests)
			uuid := uuid.New()

			// /tmp/rudder-redshift-manifests/688d39e8-90a7-4419-986d-0c14af3760e9
			// /tmp/rudder-redshift-manifests/
			sourceFile := fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				uuid.String(),
			)

			targetDir := fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Warehouse Json Uploads Tmp", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/_0/`, RudderWarehouseJsonUploadsTmp)

			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/rudderstack-events/rudder-warehouse-staging-logs/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/
			sourceFile := fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
				"rudderstack-events/rudder-warehouse-staging-logs/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)

			targetDir := fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/rudder-warehouse-staging-logs/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/
			sourceFile = fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
				"rudder-warehouse-staging-logs/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)

			targetDir = fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/
			sourceFile = fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
				"20jCt8zdozZ26iBb7xXhAas0kCs/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)

			targetDir = fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/
			sourceFile = fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
				"2021-11-11/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)

			targetDir = fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz
			// /tmp/rudder-warehouse-json-uploads-tmp/_0/DestinationType_DestinationID/
			sourceFile = fmt.Sprintf(`%v%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
				"1636604686.20jCt8zdozZ26iBb7xXhAas0kCs.280588a5-aa54-4ad3-921b-28c09969e78a.json.gz",
			)

			targetDir = fmt.Sprintf(`%v%v`,
				tmpDirPath+localTmpDirName,
				fmt.Sprintf(`%s_%s/`, "DestinationType", "DestinationID"),
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Rudder Connection Test", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, RudderTestPayload)

			// /tmp/rudder-test-payload/DestinationID.638853fe-2d60-46d3-86bb-8e6d728ecb33.1640981723.csv.gz
			// /tmp/rudder-test-payload/
			sourceFile := fmt.Sprintf(`%v%v.%v.%v.csv.gz`,
				tmpDirPath+localTmpDirName,
				"DestinationID",
				uuid.New(),
				time.Now().Unix(),
			)

			targetDir := fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)
		})

		t.Run("Random Test", func(t *testing.T) {
			localTmpDirName := fmt.Sprintf(`/%s/`, "random")

			// /tmp/random/Folder1/Folder2/Folder3/Folder4/Folder5/Folder6/Folder7/Folder8/SourceID.DestinationID.638853fe-2d60-46d3-86bb-8e6d728ecb33.1640981723.csv.gz
			// /tmp/
			sourceFile := fmt.Sprintf(`%v/%v/%v/%v/%v/%v/%v/%v/%v/%v.%v.%v.csv.gz`,
				tmpDirPath+localTmpDirName,
				"Folder1",
				"Folder2",
				"Folder3",
				"Folder4",
				"Folder5",
				"Folder6",
				"Folder7",
				"Folder8",
				"SourceID",
				"DestinationID",
				uuid.New(),
			)

			targetDir := fmt.Sprintf(`%v`,
				tmpDirPath,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/random/SourceID.DestinationID.638853fe-2d60-46d3-86bb-8e6d728ecb33.1640981723.csv.gz
			// /tmp/
			sourceFile = fmt.Sprintf(`%v%v.%v.%v.csv.gz`,
				tmpDirPath+localTmpDirName,
				"SourceID",
				"DestinationID",
				uuid.New(),
			)

			targetDir = fmt.Sprintf(`%v`,
				tmpDirPath,
			)

			createFile(t, sourceFile, targetDir)
			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/random/
			// /tmp/
			sourceFile = fmt.Sprintf(`%v`,
				tmpDirPath+localTmpDirName,
			)

			targetDir = fmt.Sprintf(`%v`,
				tmpDirPath,
			)

			onPostFileCreation(t, sourceFile, targetDir)

			// /tmp/
			// /tmp/
			sourceFile = fmt.Sprintf(`%v`,
				tmpDirPath,
			)

			targetDir = fmt.Sprintf(`%v`,
				tmpDirPath,
			)

			onPostFileCreation(t, sourceFile, targetDir)
		})
	})

	t.Run("Unique tests", func(t *testing.T) {
		testCases := []struct {
			name     string
			input    []string
			expected []string
		}{
			{name: "Unique Test 1 : ", input: []string{"a", "b", "a", "c", "d", "d"}, expected: []string{"a", "b", "c", "d"}},
			{name: "Unique Test 2 : ", input: []string{"a", "b", "c"}, expected: []string{"a", "b", "c"}},
		}
		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				require.Equal(t, tc.expected, Unique(tc.input))
			})
		}
	})
}

func TestHasAWSRoleARNInConfig(t *testing.T) {
	t.Run("Config has valid IAM Role ARN", func(t *testing.T) {
		configMap := map[string]any{
			"iamRoleARN": "someRole",
		}
		require.True(t, HasAWSRoleARNInConfig(configMap))
	})

	t.Run("Config has empty IAM Role ARN", func(t *testing.T) {
		configMap := map[string]any{
			"iamRoleARN": "",
		}
		require.False(t, HasAWSRoleARNInConfig(configMap))
	})

	t.Run("Config has no IAM Role ARN", func(t *testing.T) {
		configMap := map[string]any{}
		require.False(t, HasAWSRoleARNInConfig(configMap))
	})
}

func TestReplaceMultiRegex(t *testing.T) {
	inputs := []struct {
		expression string
		expList    map[string]string
		expected   string
	}{
		{
			expression: `CREDENTIALS = (AWS_KEY_ID='RS8trQDxFH3dbzPL' AWS_SECRET_KEY='dWcwQblVpEZgELvK' AWS_TOKEN='BxyNrYig8z5yXPpiEMK8niux')`,
			expList: map[string]string{
				"AWS_KEY_ID='[^']*'":     "AWS_KEY_ID='***'",
				"AWS_SECRET_KEY='[^']*'": "AWS_SECRET_KEY='***'",
				"AWS_TOKEN='[^']*'":      "AWS_TOKEN='***'",
			},
			expected: `CREDENTIALS = (AWS_KEY_ID='***' AWS_SECRET_KEY='***' AWS_TOKEN='***')`,
		},
		{
			expression: `STORAGE_INTEGRATION = 'VAVDUDJPxa2w8vk1EY6BA4on'`,
			expList: map[string]string{
				"STORAGE_INTEGRATION = '[^']*'": "STORAGE_INTEGRATION = '***'",
			},
			expected: `STORAGE_INTEGRATION = '***'`,
		},
		{
			expression: `ACCESS_KEY_ID 'RS8trQDxFH3dbzPL' SECRET_ACCESS_KEY 'dWcwQblVpEZgELvK' SESSION_TOKEN 'BxyNrYig8z5yXPpiEMK8niux'`,
			expList: map[string]string{
				"ACCESS_KEY_ID '[^']*'":     "ACCESS_KEY_ID '***'",
				"SECRET_ACCESS_KEY '[^']*'": "SECRET_ACCESS_KEY '***'",
				"SESSION_TOKEN '[^']*'":     "SESSION_TOKEN '***'",
			},
			expected: `ACCESS_KEY_ID '***' SECRET_ACCESS_KEY '***' SESSION_TOKEN '***'`,
		},
		{
			expression: `CREDENTIALS ( 'awsKeyId' = 'RS8trQDxFH3dbzPL', 'awsSecretKey' = 'dWcwQblVpEZgELvK', 'awsSessionToken' = 'BxyNrYig8z5yXPpiEMK8niux' )`,
			expList: map[string]string{
				"'awsKeyId' = '[^']*'":        "'awsKeyId' = '***'",
				"'awsSecretKey' = '[^']*'":    "'awsSecretKey' = '***'",
				"'awsSessionToken' = '[^']*'": "'awsSessionToken' = '***'",
			},
			expected: `CREDENTIALS ( 'awsKeyId' = '***', 'awsSecretKey' = '***', 'awsSessionToken' = '***' )`,
		},
	}
	for _, input := range inputs {
		got, err := ReplaceMultiRegex(input.expression, input.expList)
		require.NoError(t, err)
		require.Equal(t, got, input.expected)
	}
}

func TestGetObjectStorageConfig(t *testing.T) {
	sampleWorkspaceID := "someWorkspaceID"
	sampleAccessKeyID := "someAccessKeyID"
	sampleAccessKey := "someAccessKey"
	t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID", sampleAccessKeyID)
	t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY", sampleAccessKey)

	t.Run("S3 without role or keys falls back to the copy-user credentials", func(t *testing.T) {
		config := GetObjectStorageConfig(ObjectStorageOptsT{
			Provider:    "S3",
			Config:      map[string]any{},
			WorkspaceID: sampleWorkspaceID,
		})
		require.NotNil(t, config)
		require.Equal(t, sampleWorkspaceID, config["externalID"])
		require.Equal(t, sampleAccessKeyID, config["accessKeyID"])
		require.Equal(t, sampleAccessKey, config["accessKey"])
	})

	t.Run("S3 with AccessKeys keeps user keys, no copy-user injection", func(t *testing.T) {
		config := GetObjectStorageConfig(ObjectStorageOptsT{
			Provider: "S3",
			Config: map[string]any{
				"accessKeyID": "someOtherAccessKeyID",
				"accessKey":   "someOtherAccessKey",
			},
			WorkspaceID: sampleWorkspaceID,
		})
		require.NotNil(t, config)
		require.Equal(t, sampleWorkspaceID, config["externalID"])
		require.Equal(t, "someOtherAccessKeyID", config["accessKeyID"])
		require.Equal(t, "someOtherAccessKey", config["accessKey"])
	})

	t.Run("S3 with iamRoleARN keeps role, no copy-user injection", func(t *testing.T) {
		config := GetObjectStorageConfig(ObjectStorageOptsT{
			Provider:    "S3",
			Config:      map[string]any{"iamRoleARN": "arn:aws:iam::123:role/x"},
			WorkspaceID: sampleWorkspaceID,
		})
		require.NotNil(t, config)
		require.Equal(t, sampleWorkspaceID, config["externalID"])
		require.NotContains(t, config, "accessKeyID")
		require.NotContains(t, config, "accessKey")
	})

	t.Run("GCS carries the workspace ID and federation role without mutating the input", func(t *testing.T) {
		t.Setenv("RUDDER_GCP_FEDERATION_AWS_ROLE_ARN", "arn:aws:iam::422074288268:role/rudderstack-gcp-federation")
		t.Setenv("AWS_REGION", "eu-west-1")
		original := map[string]any{"bucketName": "some-bucket"}
		config := GetObjectStorageConfig(ObjectStorageOptsT{Provider: "GCS", Config: original, WorkspaceID: sampleWorkspaceID})
		require.Equal(t, sampleWorkspaceID, config["workspaceID"])
		require.Equal(t, "arn:aws:iam::422074288268:role/rudderstack-gcp-federation", config["workloadIdentityAWSRoleARN"])
		require.Equal(t, "eu-west-1", config["workloadIdentityAWSRegion"])
		require.Equal(t, "some-bucket", config["bucketName"])
		require.NotContains(t, original, "workspaceID")
	})

	t.Run("UseRudderStorage returns rudder config without static creds", func(t *testing.T) {
		config := GetObjectStorageConfig(ObjectStorageOptsT{
			Provider:         "S3",
			Config:           map[string]any{},
			UseRudderStorage: true,
		})
		require.NotNil(t, config)
		require.NotContains(t, config, "accessKeyID")
		require.NotContains(t, config, "accessKey")
	})
}

func TestGetRudderObjectStorageConfig(t *testing.T) {
	t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY_ID", "shouldNotBeUsed")
	t.Setenv("RUDDER_AWS_S3_COPY_USER_ACCESS_KEY", "shouldNotBeUsed")
	config := GetRudderObjectStorageConfig("")
	require.NotEmpty(t, config["bucketName"])
	require.NotContains(t, config, "accessKeyID")
	require.NotContains(t, config, "accessKey")
}

// FolderExists Check if folder exists at particular path
func FolderExists(path string) (bool, error) {
	fileInfo, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	return fileInfo.IsDir(), nil
}

// FileExists Check if file exists at particular path
func FileExists(path string) (bool, error) {
	fileInfo, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	return !fileInfo.IsDir(), nil
}

func TestMapLookup(t *testing.T) {
	m := map[string]any{
		"foo": "bar",
		"baz": "qux",
	}
	require.Nil(t, MapLookup(m, "foo", "baz"))

	m = map[string]any{
		"foo": map[string]any{
			"baz": "qux",
		},
	}
	require.Equal(t, "qux", MapLookup(m, "foo", "baz"))

	m = map[string]any{
		"hello": map[string]any{
			"foo": "bar",
		},
	}
	require.Nil(t, MapLookup(m, "foo"))
}

func TestNestedMapLookup(t *testing.T) {
	m1 := map[string]any{
		"nestedKey1": map[string]any{
			"nestedKey2": map[string]any{
				"nestedKey3": "nestedValue2",
			},
			"nestedKey4": "nestedValue4",
		},
		"key5":      "value5",
		"arrayKey6": []any{1, "sow"},
	}

	type testCaseT struct {
		caseName      string
		inputKeys     []string
		expectedValue any
		expectedError error
	}

	testCases := []testCaseT{
		{
			caseName:  "nested-keys are found",
			inputKeys: []string{"nestedKey1", "nestedKey2"},
			expectedValue: map[string]any{
				"nestedKey3": "nestedValue2",
			},
		},
		{
			caseName:      "single-key is found",
			inputKeys:     []string{"key5"},
			expectedValue: "value5",
		},
		{
			caseName:      "one of the key is not found",
			inputKeys:     []string{"nestedKey1", "nestedKey3"},
			expectedError: fmt.Errorf("key: nestedKey3 not found"),
		},
		{
			caseName:      "arrayKey nested lookup not valid",
			inputKeys:     []string{"arrayKey6", "someInternalKey"},
			expectedError: fmt.Errorf("malformed structure at %#v", []any{1, "sow"}),
		},
		{
			caseName:      "one of the nestedKeys are not found",
			inputKeys:     []string{"nestedKey1", "nestedKey2", "nestedKey6", "nestedKey7"},
			expectedError: fmt.Errorf("key: nestedKey6 not found"),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.caseName, func(t *testing.T) {
			val, err := NestedMapLookup(m1, testCase.inputKeys...)
			if err != nil {
				require.EqualError(t, err.Err, testCase.expectedError.Error())
				return
			}
			require.Equal(t, testCase.expectedValue, val)
		})
	}
	t.Run("key not present at all(at level-0)", func(t *testing.T) {
		searchMap1 := map[string]any{}
		v, searchErr := NestedMapLookup(searchMap1, "key", "key")
		require.Equal(t, v, nil)
		require.Error(t, searchErr.Err)
		require.EqualError(t, searchErr.Err, "key: key not found")
		require.Equal(t, searchErr.Level, 0)
	})

	t.Run("key not found at level-1", func(t *testing.T) {
		searchMap1 := map[string]any{
			"key": map[string]any{},
		}
		_, searchErr := NestedMapLookup(searchMap1, "key", "key")
		require.Error(t, searchErr.Err)
		require.EqualError(t, searchErr.Err, "key: key not found")
		require.Equal(t, searchErr.Level, 1)
	})
	t.Run("key not found at level-0", func(t *testing.T) {
		searchMap1 := map[string]any{}
		_, searchErr := NestedMapLookup(searchMap1, "key", "key")
		require.Error(t, searchErr.Err)
		require.EqualError(t, searchErr.Err, "key: key not found")
		require.Equal(t, searchErr.Level, 0)
	})
}

func TestGetDiskUsage(t *testing.T) {
	initMisc()
	// Create a temp file
	tmpDirPath := t.TempDir()
	tempFilePath := filepath.Join(tmpDirPath, "tempFileForDiskUsage")
	f, err := os.OpenFile(tempFilePath, os.O_CREATE|os.O_RDWR, 0o755) // skipcq: GSC-G302
	require.NoError(t, err)

	defer func() { _ = f.Close() }()
	defer os.Remove(tempFilePath)

	err = f.Truncate(1024 * 1024)
	require.NoError(t, err)

	fileSize, err := os.Stat(tempFilePath)
	require.NoError(t, err)
	fileDiskUsage, err := GetDiskUsageOfFile(tempFilePath)
	require.NoError(t, err)
	require.EqualValues(t, 1024*1024, fileSize.Size())
	require.EqualValues(t, 0, fileDiskUsage)

	// write some bytes into the file
	_, err = f.WriteString("test")
	require.NoError(t, err)
	fileSize, err = os.Stat(tempFilePath)
	require.NoError(t, err)
	fileDiskUsage, err = GetDiskUsageOfFile(tempFilePath)
	require.NoError(t, err)

	require.EqualValues(t, 1024*1024, fileSize.Size())
	require.Greater(t, fileDiskUsage, int64(0))
}

func Test_GetInstanceID(t *testing.T) {
	t.Setenv("INSTANCE_ID", "allbirds-v0-rudderstack-gw-ha-0-85d66f748f-8w4td")
	require.Equal(t, "0", GetInstanceID())

	t.Setenv("INSTANCE_ID", "prousmtusmt-v0-rs-gw-0")
	require.Equal(t, "0", GetInstanceID())

	t.Setenv("INSTANCE_ID", "prousmtusmt-v0-rs")
	require.Equal(t, "", GetInstanceID())

	t.Setenv("INSTANCE_ID", "prousmtusmt-v0-rs-gw-10")
	require.Equal(t, "10", GetInstanceID())

	t.Setenv("INSTANCE_ID", "prousmtusmt-v0-rs-gw-ha-12-234234-10")
	require.Equal(t, "12", GetInstanceID())
}

func TestSanitizeJSON(t *testing.T) {
	tests := []struct {
		name    string
		input   json.RawMessage
		want    json.RawMessage
		wantErr bool
	}{
		{
			name:    "empty input",
			input:   json.RawMessage(``),
			want:    json.RawMessage(`{}`),
			wantErr: false,
		},
		{
			name:    "valid json",
			input:   json.RawMessage(`{"key":"value"}`),
			want:    json.RawMessage(`{"key":"value"}`),
			wantErr: false,
		},
		{
			name:    "json with null characters",
			input:   json.RawMessage(`{"key":"\u0000value\u0000"}`),
			want:    json.RawMessage(`{"key":"value"}`),
			wantErr: false,
		},
		{
			name:    "json with html entities",
			input:   json.RawMessage(`{"key":"\u0026\u0000value\u003ctest\u003e"}`),
			want:    json.RawMessage(`{"key":"\u0026value\u003ctest\u003e"}`),
			wantErr: false,
		},
		{
			name:    "invalid json",
			input:   json.RawMessage(`{"key":"value`),
			want:    nil,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := SanitizeJSON(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("sanitizeJSONForReports() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && !bytes.Equal(got, tt.want) {
				t.Errorf("sanitizeJSONForReports() = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestSanitizeString(t *testing.T) {
	testCases := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:  "empty string",
			input: "",
		},
		{
			name:     "with unicode characters",
			input:    "Start: \u0000\u0000\u0000\u0000\u0000\u0000\u0000 : End",
			expected: "Start:  : End",
		},
		{
			name:     "without unicode characters",
			input:    "Start:  : End",
			expected: "Start:  : End",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tc.expected, SanitizeString(tc.input))
		})
	}
}

func TestGetMurmurHash(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected uint64
	}{
		{
			name:     "empty string",
			input:    "",
			expected: murmur3.Sum64WithSeed([]byte(""), 0),
		},
		{
			name:     "simple string",
			input:    "test",
			expected: murmur3.Sum64WithSeed([]byte("test"), 0),
		},
		{
			name:     "string with special characters",
			input:    "test@123!#$",
			expected: murmur3.Sum64WithSeed([]byte("test@123!#$"), 0),
		},
		{
			name:     "unicode string",
			input:    "测试",
			expected: murmur3.Sum64WithSeed([]byte("测试"), 0),
		},
		{
			name:     "long string",
			input:    "this is a very long string that should still generate a fixed length hash value",
			expected: murmur3.Sum64WithSeed([]byte("this is a very long string that should still generate a fixed length hash value"), 0),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := GetMurmurHash(tt.input)
			require.Equal(t, tt.expected, result, "Hash values should match for input: %s", tt.input)
		})
	}
}

func TestAlibabaOSSDirectoryPath(t *testing.T) {
	for directoryPath, want := range map[string][2]string{
		"customer-bucket":        {"customer-bucket", ""},
		"customer-bucket/rudder": {"customer-bucket", "rudder"},
		"customer-bucket/a/b/":   {"customer-bucket", "a/b"},
		"/customer-bucket/a":     {"customer-bucket", "a"},
		"customer-bucket//a//":   {"customer-bucket", "a"},
	} {
		got := GetObjectStorageConfig(ObjectStorageOptsT{Provider: "ALIBABA_OSS", Config: map[string]any{"directoryPath": directoryPath, "region": "cn-hangzhou"}})
		require.Equal(t, want[0], got["bucketName"], directoryPath)
		require.Equal(t, want[1], got["prefix"], directoryPath)
	}
}

func TestAlibabaOSSConfigConversion(t *testing.T) {
	for _, role := range []bool{false, true} {
		for _, rudder := range []bool{false, true} {
			t.Run(fmt.Sprintf("role=%t/rudder=%t", role, rudder), func(t *testing.T) {
				source := map[string]any{"directoryPath": "customer-bucket/scoped/", "bucketName": "ignored", "prefix": "ignored", "region": "cn-hangzhou", "ossRoleArn": "oss-role", "externalID": "untrusted", "endPoint": "untrusted"}
				if role {
					source["iamRoleARN"] = "odps-role"
				} else {
					source["accessKeyId"], source["accessKeySecret"] = "id", "secret"
				}
				got := GetObjectStorageConfig(ObjectStorageOptsT{Provider: "ALIBABA_OSS", Config: source, WorkspaceID: "workspace-id", UseRudderStorage: rudder})
				require.Equal(t, "customer-bucket", got["bucketName"])
				require.Equal(t, "scoped", got["prefix"])
				require.Equal(t, "cn-hangzhou", got["region"])
				require.NotContains(t, got, "endPoint")
				require.NotContains(t, got, "useInternalEndpoint")
				require.Equal(t, role, got["roleBasedAuth"])
				if role {
					require.Equal(t, "odps-role", got["iamRoleARN"])
					require.Equal(t, "workspace-id", got["externalID"])
				} else {
					require.Equal(t, "id", got["accessKeyID"])
					require.Equal(t, "secret", got["accessKey"])
					require.NotContains(t, got, "externalID")
					require.NotContains(t, got, "iamRoleARN")
				}
				require.NotContains(t, got, "ossRoleArn")
				require.Equal(t, "untrusted", source["externalID"])
				require.Equal(t, "untrusted", source["endPoint"])
			})
		}
	}
}

func TestCloseGZ(t *testing.T) {
	initMisc()

	t.Run("returns the error when buffered data cannot be written", func(t *testing.T) {
		w, err := CreateGZ(filepath.Join(t.TempDir(), "test.gz"))
		require.NoError(t, err)
		require.NoError(t, w.WriteGZ("data"))
		require.NoError(t, w.File.Close())

		require.ErrorIs(t, w.CloseGZ(), os.ErrClosed)
	})

	t.Run("returns the error when the gzip stream cannot be finished", func(t *testing.T) {
		w, err := CreateGZ(filepath.Join(t.TempDir(), "test.gz"))
		require.NoError(t, err)
		require.NoError(t, w.WriteGZ("data"))
		require.NoError(t, w.BufWriter.Flush()) // the data stays in the gzip writer until it is closed
		require.NoError(t, w.File.Close())

		require.ErrorIs(t, w.CloseGZ(), os.ErrClosed)
	})

	t.Run("can be called again after a successful close", func(t *testing.T) {
		w, err := CreateGZ(filepath.Join(t.TempDir(), "test.gz"))
		require.NoError(t, err)
		require.NoError(t, w.WriteGZ("data"))

		require.NoError(t, w.CloseGZ())
		require.NoError(t, w.CloseGZ())
	})
}
