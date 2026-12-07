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

package controller

import (
	"fmt"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	appsv1 "k8s.io/api/apps/v1"
	utilversion "k8s.io/apimachinery/pkg/util/version"
)

// reasonImageDowngradeRefused marks a spec.image whose capabilityVersion is
// lower than one already rolled out against the node's data volume.
const reasonImageDowngradeRefused = "ImageDowngradeRefused"

// imageDowngradeError reports an image change the operator will not roll out.
type imageDowngradeError struct {
	declared string
	highest  string
}

func (e *imageDowngradeError) Error() string {
	return fmt.Sprintf(
		"spec.image.capabilityVersion %s is lower than %s, which has already "+
			"run against the data volume; Dingo's database migration cannot "+
			"be reversed, so an image that predates it may not open the "+
			"volume. Restore the image or, if the volume is compatible, set "+
			"spec.image.allowDowngradeFrom to %s",
		e.declared, e.highest, e.highest,
	)
}

// compareCapabilityVersions orders two capability versions. ok is false when
// either is not a semantic version, which the CRD pattern admits only for a
// numeric pre-release identifier with a leading zero.
func compareCapabilityVersions(a, b string) (cmp int, ok bool) {
	va, err := utilversion.ParseSemantic(a)
	if err != nil {
		return 0, false
	}
	cmp, err = va.Compare(b)
	if err != nil {
		return 0, false
	}
	return cmp, true
}

// checkImageDowngrade refuses an image whose declared capabilityVersion is
// lower than the highest one that has been Ready on the data volume. Images
// without a declared capabilityVersion carry no version the operator can
// order, so they are never refused.
func checkImageDowngrade(dn *dingov1alpha1.DingoNode) error {
	highest := dn.Status.Image.HighestCapabilityVersion
	declared := dn.Spec.Image.CapabilityVersion
	if highest == "" || declared == "" || dn.Spec.Image.Digest == "" {
		return nil
	}
	cmp, ok := compareCapabilityVersions(declared, highest)
	if !ok || cmp >= 0 {
		return nil
	}
	if allow := dn.Spec.Image.AllowDowngradeFrom; allow != "" {
		if same, ok := compareCapabilityVersions(allow, highest); ok &&
			same == 0 {
			return nil
		}
	}
	return &imageDowngradeError{declared: declared, highest: highest}
}

// recordImageHighWater raises status.image.highestCapabilityVersion once the
// StatefulSet is Ready on the image the spec renders. A held pod template
// keeps its previous image, and a rollout that is not Ready has not shown the
// volume opens under the new image, so neither raises it. A downgrade the
// spec allows lowers it, which ends the allowance.
func recordImageHighWater(
	dn *dingov1alpha1.DingoNode,
	sts *appsv1.StatefulSet,
	ready bool,
) {
	declared := dn.Spec.Image.CapabilityVersion
	if !ready || declared == "" || dn.Spec.Image.Digest == "" ||
		!resources.RunsImage(sts, dn) {
		return
	}
	// A mark that does not parse could never be compared, which would end
	// the guard for the node.
	if _, err := utilversion.ParseSemantic(declared); err != nil {
		return
	}
	highest := dn.Status.Image.HighestCapabilityVersion
	cmp, ok := compareCapabilityVersions(declared, highest)
	if highest == "" || (ok && cmp > 0) ||
		(ok && cmp < 0 && checkImageDowngrade(dn) == nil) {
		dn.Status.Image.HighestCapabilityVersion = declared
	}
}
