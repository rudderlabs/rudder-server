package bqstreamallevents

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDestConfig_Decode(t *testing.T) {
	tests := []struct {
		name      string
		input     map[string]any
		expected  destConfig
		wantError bool
	}{
		{
			name: "Valid Input",
			input: map[string]any{
				"project":     "test-project",
				"namespace":   "test-namespace",
				"credentials": "test-credentials",
			},
			expected: destConfig{
				ProjectID:   "test-project",
				Namespace:   "test_namespace",
				Credentials: "test-credentials",
			},
			wantError: false,
		},
		{
			name: "Workload identity federation",
			input: map[string]any{
				"project":                              "test-project",
				"namespace":                            "test-namespace",
				"authMethod":                           "workloadIdentityFederation",
				"workloadIdentityProjectNumber":        "123456789012",
				"workloadIdentityPoolId":               "aws-pool",
				"workloadIdentityProviderId":           "aws-provider",
				"workloadIdentityTargetServiceAccount": "rudderstack@test-project.iam.gserviceaccount.com",
			},
			expected: destConfig{
				ProjectID:                            "test-project",
				Namespace:                            "test_namespace",
				AuthMethod:                           "workloadIdentityFederation",
				WorkloadIdentityProjectNumber:        "123456789012",
				WorkloadIdentityPoolID:               "aws-pool",
				WorkloadIdentityProviderID:           "aws-provider",
				WorkloadIdentityTargetServiceAccount: "rudderstack@test-project.iam.gserviceaccount.com",
			},
			wantError: false,
		},
		{
			name: "Workload identity federation without a pool",
			input: map[string]any{
				"project":                       "test-project",
				"namespace":                     "test-namespace",
				"authMethod":                    "workloadIdentityFederation",
				"workloadIdentityProjectNumber": "123456789012",
				"workloadIdentityProviderId":    "aws-provider",
			},
			wantError: true,
		},
		{
			name: "Invalid Input",
			input: map[string]any{
				"project": 123, // Invalid type
			},
			wantError: true,
		},
		{
			name:  "Empty Map",
			input: map[string]any{},
			expected: destConfig{
				Namespace: "stringempty",
			},
			wantError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var c destConfig
			err := c.Decode(tt.input)

			if tt.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, c)
			}
		})
	}

	t.Run("workload identity federation reports every missing field", func(t *testing.T) {
		var c destConfig
		err := c.Decode(map[string]any{"authMethod": "workloadIdentityFederation"})
		require.EqualError(t, err, "workload identity federation: missing project number, pool id, provider id")
	})
}
