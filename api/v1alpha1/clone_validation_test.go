// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package v1alpha1

import (
	"os"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"
)

// persistence.cloneFrom.claimName names a PersistentVolumeClaim, so the CRD
// admits exactly the RFC 1123 subdomains the API server accepts as its name.
func TestCloneFromClaimNameIsSubdomain(t *testing.T) {
	data, err := os.ReadFile(
		"../../config/crd/bases/dingo.blinklabs.io_dingonodes.yaml",
	)
	require.NoError(t, err)
	var crd apiextensionsv1.CustomResourceDefinition
	require.NoError(t, yaml.Unmarshal(data, &crd))
	require.NotEmpty(t, crd.Spec.Versions)
	spec := crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
	claim := spec.Properties["persistence"].Properties["cloneFrom"].
		Properties["claimName"]
	require.NotEmpty(t, claim.Pattern)
	pattern := regexp.MustCompile(claim.Pattern)

	for _, name := range []string{"synced-data", "a", "data.relay-0", "a.b.c"} {
		assert.True(t, pattern.MatchString(name), "%q is a valid name", name)
	}
	for _, name := range []string{"a..b", "a.-b", "a-.b", ".a", "a.", "A"} {
		assert.False(t, pattern.MatchString(name), "%q is not", name)
	}
}
