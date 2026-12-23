package bqstreamallevents

import (
	"fmt"
	"strings"

	"github.com/mitchellh/mapstructure"

	"github.com/rudderlabs/rudder-go-kit/googleutil"

	whutils "github.com/rudderlabs/rudder-server/warehouse/utils"
)

// Decode decodes the destination configuration from the given map. Also, converts the namespace to the provider case.
// A workload identity federation config missing pool fields fails here, since retrying can't fix it.
func (d *destConfig) Decode(m map[string]any) error {
	if err := mapstructure.Decode(m, d); err != nil {
		return err
	}
	if missing := d.missingWorkloadIdentityFields(); len(missing) > 0 {
		return fmt.Errorf("workload identity federation: missing %s", strings.Join(missing, ", "))
	}
	d.Namespace = whutils.ToProviderCase(
		whutils.BQStreamAllEvents,
		whutils.ToSafeNamespace(whutils.BQStreamAllEvents, d.Namespace),
	)
	return nil
}

func (d *destConfig) missingWorkloadIdentityFields() []string {
	if d.AuthMethod != googleutil.AuthMethodWorkloadIdentityFederation {
		return nil
	}
	var missing []string
	if d.WorkloadIdentityProjectNumber == "" {
		missing = append(missing, "project number")
	}
	if d.WorkloadIdentityPoolID == "" {
		missing = append(missing, "pool id")
	}
	if d.WorkloadIdentityProviderID == "" {
		missing = append(missing, "provider id")
	}
	return missing
}
