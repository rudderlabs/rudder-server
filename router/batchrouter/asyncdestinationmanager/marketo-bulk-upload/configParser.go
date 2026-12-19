package marketobulkupload

import (
	"fmt"
	"regexp"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// munchkinIdRegex limits a munchkin id to characters that keep it a single host label
// in the request URLs (https://<munchkinId>.mktorest.com/...).
var munchkinIdRegex = regexp.MustCompile(`^[A-Za-z0-9-]+$`)

func validateMunchkinId(munchkinId string) error {
	if !munchkinIdRegex.MatchString(munchkinId) {
		return fmt.Errorf("invalid munchkinId %q: only letters, digits and hyphens are allowed", munchkinId)
	}
	return nil
}

func (m *MarketoConfig) UnmarshalJSON(data []byte) error {
	var intermediate intermediateMarketoConfig

	// use fastjson to parse the JSON
	if err := jsonrs.Unmarshal(data, &intermediate); err != nil {
		return err
	}

	m.ClientId = intermediate.ClientId
	m.ClientSecret = intermediate.ClientSecret
	m.MunchkinId = intermediate.MunchkinId
	m.DeduplicationField = intermediate.DeduplicationField
	m.FieldsMapping = make(map[string]string)

	for _, mapping := range intermediate.ColumnFieldsMapping {
		from, fromOk := mapping["from"]
		to, toOk := mapping["to"]
		if fromOk && toOk {
			m.FieldsMapping[from] = to
		}
	}

	return nil
}
