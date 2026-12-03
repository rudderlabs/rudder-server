package maxcompute

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"unicode"

	"github.com/rudderlabs/rudder-go-kit/filemanager"
	"github.com/rudderlabs/rudder-go-kit/logger"

	"github.com/rudderlabs/rudder-server/utils/misc"
	"github.com/rudderlabs/rudder-server/utils/privateip"
	"github.com/rudderlabs/rudder-server/warehouse/integrations/types"
	"github.com/rudderlabs/rudder-server/warehouse/internal/model"
	"github.com/rudderlabs/rudder-server/warehouse/logfield"
	warehouseutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

var (
	ossBucketPattern   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)
	ossRegionPattern   = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*$`)
	ossReadRolePattern = regexp.MustCompile(`^acs:ram::[0-9]+:role/[A-Za-z0-9.-]{1,64}$`)
)

type loadFolder struct {
	location string
}

func safeLoadLiteral(value string) bool {
	if value == "" {
		return false
	}
	for _, char := range value {
		if char == '\'' || char == '\\' || unicode.IsControl(char) {
			return false
		}
	}
	return true
}

// preparedLoadFiles validates the complete upload before the first LOAD runs.
func (m *MaxCompute) preparedLoadFiles(ctx context.Context, files []warehouseutils.LoadFile) ([]loadFolder, error) {
	if err := validateSettings(m.warehouse.Destination.Config, m.warehouse.Destination.WorkspaceID); err != nil {
		return nil, err
	}
	converted := misc.GetObjectStorageConfig(misc.ObjectStorageOptsT{
		Provider: warehouseutils.AlibabaOSS, Config: m.warehouse.Destination.Config,
		WorkspaceID: m.warehouse.Destination.WorkspaceID,
	})
	dialer, err := privateip.NewFileManagerDialer(m.conf, warehouseutils.AlibabaOSS)
	if err != nil {
		return nil, errors.New("creating MaxCompute OSS dialer failed")
	}
	fm, err := filemanager.New(&filemanager.Settings{Provider: warehouseutils.AlibabaOSS, Config: converted, Conf: m.conf, Dialer: dialer})
	if err != nil {
		return nil, errors.New("creating MaxCompute OSS filemanager failed")
	}
	bucket, _ := converted["bucketName"].(string)
	region, _ := converted["region"].(string)
	if !ossBucketPattern.MatchString(bucket) || !ossRegionPattern.MatchString(region) || !safeLoadLiteral(bucket) {
		return nil, errors.New("invalid MaxCompute OSS source")
	}
	role, _ := m.warehouse.Destination.Config["ossRoleArn"].(string)
	if !ossReadRolePattern.MatchString(role) {
		return nil, errors.New("invalid MaxCompute OSS read role")
	}
	folders := make([]loadFolder, 0, len(files))
	seen := make(map[string]bool, len(files))
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := validateLocation(file.Location, converted); err != nil {
			return nil, err
		}
		key, err := fm.GetObjectNameFromLocation(file.Location)
		if err != nil || !safeLoadLiteral(key) {
			return nil, errors.New("invalid MaxCompute OSS object name")
		}
		lastSlash := strings.LastIndexByte(key, '/')
		if lastSlash <= 0 || lastSlash == len(key)-1 {
			return nil, errors.New("MaxCompute OSS load file has no folder")
		}
		folderKey := key[:lastSlash+1]
		if !safeLoadLiteral(folderKey) {
			return nil, errors.New("invalid MaxCompute OSS folder")
		}
		location := "oss://oss-" + region + "-internal.aliyuncs.com/" + bucket + "/" + folderKey
		if !seen[location] {
			seen[location] = true
			folders = append(folders, loadFolder{location: location})
		}
	}
	return folders, nil
}

func (m *MaxCompute) loadStatement(table, folder string) (string, error) {
	role, _ := m.warehouse.Destination.Config["ossRoleArn"].(string)
	if !ossReadRolePattern.MatchString(role) || !safeLoadLiteral(folder) || !strings.HasSuffix(folder, "/") {
		return "", errors.New("invalid MaxCompute LOAD location or read role")
	}
	return "LOAD INTO TABLE " + table + " FROM LOCATION '" + folder + "'" +
		" ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe' WITH SERDEPROPERTIES (" +
		"'odps.properties.rolearn'='" + role + "') STORED AS TEXTFILE", nil
}

func (m *MaxCompute) loadFolder(ctx context.Context, table string, folder loadFolder) (int64, error) {
	statement, err := m.loadStatement(table, folder.location)
	if err != nil {
		return 0, err
	}
	rows, err := m.runSQL(ctx, statement, true)
	if err == nil && m.logger != nil {
		m.logger.Infon("MaxCompute LOAD complete", logger.NewStringField(logfield.TableName, table),
			logger.NewIntField(logfield.TotalRows, rows))
	}
	return rows, err
}

func (m *MaxCompute) loadTable(ctx context.Context, table string, files []warehouseutils.LoadFile) (*types.LoadTableStats, error) {
	return m.loadFiles(ctx, table, files, true)
}

// loadFiles LOADs the files' folders into table. refreshView recreates the table's dedupe view
// first; validation passes false because its throwaway table already got its view from CreateTable.
func (m *MaxCompute) loadFiles(ctx context.Context, table string, files []warehouseutils.LoadFile, refreshView bool) (*types.LoadTableStats, error) {
	name, err := m.qualified(table)
	if err != nil {
		return nil, err
	}
	result := &types.LoadTableStats{}
	if len(files) == 0 {
		return result, nil
	}
	folders, err := m.preparedLoadFiles(ctx, files)
	if err != nil {
		return nil, err
	}
	if refreshView && !m.warehouse.GetBoolDestinationConfig(model.SkipViewsSetting) {
		columns, err := m.viewColumns(ctx, table)
		if err != nil {
			return nil, err
		}
		if err := m.createTableView(ctx, table, columns); err != nil {
			return nil, err
		}
	}
	for _, folder := range folders {
		rows, err := m.loadFolder(ctx, name, folder)
		if err != nil {
			return nil, err
		}
		if rows < 0 {
			result.RowsInserted = -1 // unknown: never present a partial count as complete
		} else if result.RowsInserted >= 0 {
			result.RowsInserted += rows
		}
	}
	if m.logger != nil {
		m.logger.Infon("MaxCompute table LOAD complete", logger.NewStringField(logfield.TableName, table),
			logger.NewIntField("folderCount", int64(len(folders))), logger.NewIntField(logfield.TotalRows, result.RowsInserted))
	}
	return result, nil
}

// viewColumns returns the columns a table's dedupe view selects. The upload's warehouse schema
// already includes columns added in this sync, while the catalog can lag behind a schema or table
// created moments earlier, so the catalog is only the fallback when the upload has no schema.
func (m *MaxCompute) viewColumns(ctx context.Context, table string) (model.TableSchema, error) {
	if m.uploader != nil {
		if columns := m.uploader.GetTableSchemaInWarehouse(table); len(columns) > 0 {
			return columns, nil
		}
	}
	schema, err := m.FetchSchema(ctx)
	if err != nil {
		return nil, err
	}
	if len(schema[table]) == 0 {
		return nil, fmt.Errorf("MaxCompute view schema for %q unavailable in catalog", table)
	}
	return schema[table], nil
}

func validateLocation(location string, settings map[string]any) error {
	u, err := url.Parse(location)
	if err != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || u.Opaque != "" || u.Port() != "" {
		return errors.New("invalid MaxCompute OSS load file location")
	}
	bucket, _ := settings["bucketName"].(string)
	region, _ := settings["region"].(string)
	if !ossBucketPattern.MatchString(bucket) || !ossRegionPattern.MatchString(region) {
		return errors.New("invalid MaxCompute OSS source")
	}
	host := u.Hostname()
	public := "oss-" + region + ".aliyuncs.com"
	internal := "oss-" + region + "-internal.aliyuncs.com"
	virtual := host == bucket+"."+public || host == bucket+"."+internal
	pathStyle := host == public || host == internal
	if (!virtual && !pathStyle) || u.Path == "" || u.Path == "/" || (pathStyle && !strings.HasPrefix(u.Path, "/"+bucket+"/")) {
		return errors.New("MaxCompute load file is not in the configured OSS bucket")
	}
	return nil
}
