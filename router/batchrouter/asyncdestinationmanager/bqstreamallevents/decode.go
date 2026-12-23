package bqstreamallevents

import (
	"fmt"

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
	if field := d.missingWorkloadIdentityField(); field != "" {
		return fmt.Errorf("workload identity federation: %s is required", field)
	}
	d.Namespace = whutils.ToProviderCase(
		whutils.BQStreamAllEvents,
		whutils.ToSafeNamespace(whutils.BQStreamAllEvents, d.Namespace),
	)
	return nil
}

func (d *destConfig) missingWorkloadIdentityField() string {
	if d.AuthMethod != googleutil.AuthMethodWorkloadIdentityFederation {
		return ""
	}
	switch {
	case d.WorkloadIdentityProjectNumber == "":
		return "project number"
	case d.WorkloadIdentityPoolID == "":
		return "pool id"
	case d.WorkloadIdentityProviderID == "":
		return "provider id"
	}
	return ""
}
