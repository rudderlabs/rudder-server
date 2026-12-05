package batch_test

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/rudder-go-kit/filemanager"

	backendconfig "github.com/rudderlabs/rudder-server/backend-config"
	"github.com/rudderlabs/rudder-server/regulation-worker/internal/delete/batch"
	"github.com/rudderlabs/rudder-server/regulation-worker/internal/model"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/utils/testconfig"
)

var (
	regexRequiredSuffix = regexp.MustCompile(".json.gz$")
	mockBucketLocation  string
)

const mockBucket = "mockBucket"

func TestBatchDelete(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name           string
		job            model.Job
		dest           *backendconfig.DestinationT
		expectedErr    error
		expectedStatus model.JobStatus
	}{
		{
			name: "testing batch deletion flow by deletion from mock_batch destination",
			job: model.Job{
				ID:            1,
				WorkspaceID:   "1001",
				DestinationID: "1234",
				Status:        model.JobStatus{Status: model.JobStatusPending},
				Users: []model.User{
					{
						ID: "Jermaine1473336609491897794707338",
						Attributes: map[string]string{
							"phone": "6463633841",
							"email": "dorowane8n285680461479465450293436@gmail.com",
						},
					},
					{
						ID: "Mercie8221821544021583104106123",
						Attributes: map[string]string{
							"email": "dshirilad8536019424659691213279980@gmail.com",
						},
					},
					{
						ID: "Claiborn443446989226249191822329",
						Attributes: map[string]string{
							"phone": "8782905113",
						},
					},
				},
			},
			dest: &backendconfig.DestinationT{
				Config: map[string]any{
					"bucketName":  "regulation-test-data",
					"accessKeyID": "abc",
					"accessKey":   "xyz",
					"enableSSE":   false,
					"prefix":      "reg-original",
				},
				DestinationDefinition: backendconfig.DestinationDefinitionT{
					Name: "S3",
				},
			},
		},
	}
	bm := batch.BatchManager{
		FMFactory: mockFileManagerFactory,
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			status := bm.Delete(ctx, tt.job, tt.dest)
			require.Equal(t, model.JobStatus{Status: model.JobStatusComplete}, status)

			searchDir := mockBucketLocation
			var cleanedFilesList []string
			err := filepath.Walk(searchDir, func(path string, f os.FileInfo, err error) error {
				if regexRequiredSuffix.MatchString(path) {
					cleanedFilesList = append(cleanedFilesList, path)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			sort.Strings(cleanedFilesList)

			searchDir = "./goldenFile"
			var goldenFilesList []string
			err = filepath.Walk(searchDir, func(path string, f os.FileInfo, err error) error {
				if regexRequiredSuffix.MatchString(path) {
					goldenFilesList = append(goldenFilesList, path)
				}
				return nil
			})
			require.NoError(t, err)
			sort.Strings(goldenFilesList)
			require.Equal(t, len(goldenFilesList), len(cleanedFilesList), "actual number of files in destination bucket different than expected")
			for i := 0; i < len(goldenFilesList); i++ {
				require.Equalf(t,
					readGzippedFile(t, goldenFilesList[i]), readGzippedFile(t, cleanedFilesList[i]),
					"comparing: %v against %v", goldenFilesList[i], cleanedFilesList[i],
				)
			}
			err = os.RemoveAll(mockBucketLocation)
			require.NoError(t, err)
		})
	}
}

func TestBatchDeleteTestConfigMode(t *testing.T) {
	newDest := func(destType string, withEndpoint bool) *backendconfig.DestinationT {
		destConfig := map[string]any{"bucketName": "regulation-test-data"}
		if withEndpoint {
			destConfig["endPoint"] = "http://localhost:9000"
		}
		return &backendconfig.DestinationT{
			ID:                    "1234",
			Config:                destConfig,
			DestinationDefinition: backendconfig.DestinationDefinitionT{Name: destType},
		}
	}
	job := model.Job{ID: 1, WorkspaceID: "1001", DestinationID: "1234", Status: model.JobStatus{Status: model.JobStatusPending}}

	newManager := func(t *testing.T) (*batch.BatchManager, *int) {
		factoryCalls := new(int)
		return &batch.BatchManager{FMFactory: func(settings *filemanager.Settings) (filemanager.FileManager, error) {
			*factoryCalls++
			fm, err := mockFileManagerFactory(settings)
			if err == nil {
				t.Cleanup(func() { _ = os.RemoveAll(filepath.Dir(mockBucketLocation)) })
			}
			return fm, err
		}}, factoryCalls
	}

	t.Run("aborted for an S3 endpoint when blocked", func(t *testing.T) {
		t.Setenv("RSERVER_FILE_MANAGER_S3_TEST_CONFIG_MODE", "block")
		bm, factoryCalls := newManager(t)

		status := bm.Delete(context.Background(), job, newDest("S3", true))
		require.Equal(t, model.JobStatusAborted, status.Status)
		require.ErrorIs(t, status.Error, testconfig.ErrBlocked)
		require.Zero(t, *factoryCalls)
	})

	t.Run("S3_DATALAKE uses the S3 keys", func(t *testing.T) {
		t.Setenv("RSERVER_FILE_MANAGER_S3_TEST_CONFIG_MODE", "block")
		bm, factoryCalls := newManager(t)

		status := bm.Delete(context.Background(), job, newDest("S3_DATALAKE", true))
		require.Equal(t, model.JobStatusAborted, status.Status)
		require.ErrorIs(t, status.Error, testconfig.ErrBlocked)
		require.Zero(t, *factoryCalls)
	})

	t.Run("S3 without an endpoint is deleted from when blocked", func(t *testing.T) {
		t.Setenv("RSERVER_FILE_MANAGER_S3_TEST_CONFIG_MODE", "block")
		bm, factoryCalls := newManager(t)

		status := bm.Delete(context.Background(), job, newDest("S3", false))
		require.Equal(t, model.JobStatusComplete, status.Status)
		require.NoError(t, status.Error)
		require.Equal(t, 1, *factoryCalls)
	})

	t.Run("S3 with an endpoint reaches the file manager when reported", func(t *testing.T) {
		t.Setenv("RSERVER_FILE_MANAGER_S3_TEST_CONFIG_MODE", "report")
		bm, factoryCalls := newManager(t)

		status := bm.Delete(context.Background(), job, newDest("S3", true))
		require.Equal(t, model.JobStatusComplete, status.Status)
		require.NoError(t, status.Error)
		require.Equal(t, 1, *factoryCalls)
	})
}

func TestBatchDeleteBlockPrivateIPs(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)

	dest := &backendconfig.DestinationT{
		ID: "1234",
		Config: map[string]any{
			"bucketName":      "regulation-test-data",
			"endPoint":        strings.TrimPrefix(srv.URL, "http://"),
			"accessKeyID":     "key",
			"secretAccessKey": "secret",
			"useSSL":          false,
		},
		DestinationDefinition: backendconfig.DestinationDefinitionT{Name: "MINIO"},
	}
	job := model.Job{ID: 1, WorkspaceID: "1001", DestinationID: "1234", Status: model.JobStatus{Status: model.JobStatusPending}}
	bm := batch.BatchManager{FMFactory: filemanager.New}

	t.Run("loopback endpoint is refused when blocked", func(t *testing.T) {
		t.Setenv("RSERVER_FILE_MANAGER_MINIO_BLOCK_PRIVATE_IPS", "true")

		status := bm.Delete(context.Background(), job, dest)
		require.Equal(t, model.JobStatusAborted, status.Status)
		require.ErrorIs(t, status.Error, privateip.ErrDenied)
		require.Zero(t, requests.Load())
	})

	t.Run("loopback endpoint is reached when only router settings block", func(t *testing.T) {
		t.Setenv("RSERVER_ROUTER_BLOCK_PRIVATE_IPS", "true")
		t.Setenv("RSERVER_ROUTER_MINIO_BLOCK_PRIVATE_IPS", "true")

		_ = bm.Delete(context.Background(), job, dest)
		require.Positive(t, requests.Load())
	})

	t.Run("loopback endpoint is reached when not blocked", func(t *testing.T) {
		requests.Store(0)
		_ = bm.Delete(context.Background(), job, dest)
		require.Positive(t, requests.Load())
	})
}

// readGzippedFile returns the decompressed contents of a gzipped file. The golden files are
// compared after decompression because gzip's encoding is not stable across Go releases -
// go1.27 changed compress/flate - while the records they hold must stay identical.
func readGzippedFile(t *testing.T, path string) []byte {
	t.Helper()

	f, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()

	gzipReader, err := gzip.NewReader(f)
	require.NoError(t, err)
	defer func() { _ = gzipReader.Close() }()

	content, err := io.ReadAll(gzipReader)
	require.NoError(t, err)
	return content
}

// creates a tmp directory and copy all the content of testData in it, to use it as mockBucket & store it in the mockFileManager struct.
func mockFileManagerFactory(_ *filemanager.Settings) (filemanager.FileManager, error) {
	// create tmp directory
	// parent directory of all the temporary files created/downloaded in the process of deletion.
	tmpDirPath, err := os.MkdirTemp("", "")
	if err != nil {
		panic(err)
	}
	// copy all content of testData in the tmp directory
	_, err = exec.Command("cp", "-r", mockBucket, tmpDirPath).Output()
	if err != nil {
		return nil, fmt.Errorf("error while running cp command: %s", err)
	}
	// mockBucketLocation = fmt.Sprintf("%s%s", tmpDirPath, "/mockBucket")
	mockBucketLocation = fmt.Sprintf("%s/%s", tmpDirPath, mockBucket)
	// store the location in mockBucketLocation.
	return &mockFileManager{
		mockBucketLocation: mockBucketLocation,
	}, nil
}

type mockFileManager struct {
	mockBucketLocation string
	listCalled         bool
}

func (*mockFileManager) SetTimeout(_ time.Duration) {}

// Given a file pointer with cleaned file content upload to the appropriate destination, with the same name as the original.
func (fm *mockFileManager) Upload(_ context.Context, file *os.File, prefixes ...string) (filemanager.UploadedFile, error) {
	splitFileName := strings.Split(file.Name(), "/")
	fileName := ""
	if len(prefixes) > 0 {
		fileName = strings.Join(prefixes, "/") + "/"
	}
	fileName += splitFileName[len(splitFileName)-1]
	// copy the content of the file to mockBucketLocation+fileName
	finalFileName := fmt.Sprintf("%s/%s", fm.mockBucketLocation, fileName)
	uploadFilePtr, err := os.OpenFile(finalFileName, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return filemanager.UploadedFile{}, err
	}
	defer func() { _ = uploadFilePtr.Close() }()
	_, err = io.Copy(uploadFilePtr, file)
	if err != nil {
		return filemanager.UploadedFile{}, err
	}

	return filemanager.UploadedFile{
		Location:   fm.mockBucketLocation + "/" + fileName,
		ObjectName: fileName,
	}, nil
}

func (fm *mockFileManager) UploadReader(_ context.Context, _ string, rdr io.Reader) (filemanager.UploadedFile, error) {
	fileName := uuid.New().String()
	finalFileName := fmt.Sprintf("%s/%s", fm.mockBucketLocation, fileName)
	uploadFilePtr, err := os.OpenFile(finalFileName, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return filemanager.UploadedFile{}, err
	}
	defer func() { _ = uploadFilePtr.Close() }()
	_, err = io.Copy(uploadFilePtr, rdr)
	if err != nil {
		return filemanager.UploadedFile{}, err
	}

	return filemanager.UploadedFile{
		Location:   fm.mockBucketLocation + "/" + fileName,
		ObjectName: fileName,
	}, nil
}

// Given a file name download and simply save it in the given file pointer.
func (fm *mockFileManager) Download(_ context.Context, outputFilePtr io.WriterAt, location string, _ ...filemanager.DownloadOption) error {
	finalFileName := fmt.Sprintf("%s%s%s", fm.mockBucketLocation, "/", location)
	uploadFilePtr, err := os.OpenFile(finalFileName, os.O_RDWR, 0o644)
	if err != nil {
		if strings.Contains(finalFileName, batch.StatusTrackerFileName) {
			return nil
		}
		return err
	}
	_, err = io.Copy(io.NewOffsetWriter(outputFilePtr, 0), uploadFilePtr)
	if err != nil {
		return err
	}

	return nil
}

// Given a file name as the key, delete if it is present in the bucket.
func (fm *mockFileManager) Delete(_ context.Context, keys []string) error {
	for _, key := range keys {
		fileLocation := fmt.Sprint(fm.mockBucketLocation, "/", key)
		_, err := exec.Command("rm", "-rf", fileLocation).Output()
		if err != nil {
			return err
		}
	}
	return nil
}

// given prefix & maxItems, return with the list of FileObject in the bucket.
func (fm *mockFileManager) ListFilesWithPrefix(_ context.Context, _, _ string, _ int64) filemanager.ListSession {
	return fm
}

func (fm *mockFileManager) Next() (fileObjects []*filemanager.FileInfo, err error) {
	if fm.listCalled {
		return []*filemanager.FileInfo{}, nil
	}
	fm.listCalled = true
	searchDir := fm.mockBucketLocation
	err = filepath.Walk(searchDir, func(path string, f os.FileInfo, err error) error {
		splitStr := strings.Split(path, mockBucket)
		finalStr := strings.TrimLeft(splitStr[len(splitStr)-1], "/")
		if finalStr != "" {
			fileObjects = append(fileObjects, &filemanager.FileInfo{Key: splitStr[len(splitStr)-1]})
		}
		return nil
	})
	if err != nil {
		panic(err)
	}
	return fileObjects, nil
}

func (*mockFileManager) GetObjectNameFromLocation(string) (string, error) {
	return "", nil
}

func (*mockFileManager) GetDownloadKeyFromFileLocation(_ string) string {
	return ""
}

func (*mockFileManager) Prefix() string {
	return ""
}
