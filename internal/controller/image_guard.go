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
	"cmp"
	"context"
	"fmt"
	"strconv"
	"strings"

	dingov1alpha1 "github.com/blinklabs-io/dingo-operator/api/v1alpha1"
	"github.com/blinklabs-io/dingo-operator/internal/resources"
	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilversion "k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// reasonImageDowngradeRefused marks a spec.image whose capabilityVersion is
// lower than one already rolled out against the node's data volume.
const reasonImageDowngradeRefused = "ImageDowngradeRefused"

// imageDowngradeError reports an image change the operator will not roll out.
// unordered marks a declared version that is not a semantic version, which
// cannot be shown to be at or above the mark.
type imageDowngradeError struct {
	declared  string
	highest   string
	unordered bool
}

func (e *imageDowngradeError) Error() string {
	relation := "is lower than"
	if e.unordered {
		relation = "is not a semantic version, so it cannot be ordered " +
			"against"
	}
	return fmt.Sprintf(
		"spec.image.capabilityVersion %s %s %s, which has already "+
			"run against the data volume; Dingo's database migration cannot "+
			"be reversed, so an image that predates it may not open the "+
			"volume. Restore the image or, if the volume is compatible, set "+
			"spec.image.allowDowngradeFrom to %s",
		e.declared, relation, e.highest, e.highest,
	)
}

// compareCapabilityVersions orders two capability versions by semantic
// version precedence. ok is false when either does not parse as a semantic
// version; the CRD pattern admits some values that do not.
func compareCapabilityVersions(a, b string) (order int, ok bool) {
	va, err := utilversion.ParseSemantic(a)
	if err != nil {
		return 0, false
	}
	vb, err := utilversion.ParseSemantic(b)
	if err != nil {
		return 0, false
	}
	if order = cmp.Or(
		cmp.Compare(va.Major(), vb.Major()),
		cmp.Compare(va.Minor(), vb.Minor()),
		cmp.Compare(va.Patch(), vb.Patch()),
	); order != 0 {
		return order, true
	}
	return comparePreReleases(va.PreRelease(), vb.PreRelease()), true
}

// comparePreReleases orders two pre-release strings as semantic versioning
// does: none sorts above any, numeric identifiers compare numerically and
// below alphanumeric ones, and a shorter list sorts below a longer one it
// prefixes.
func comparePreReleases(a, b string) int {
	switch {
	case a == b:
		return 0
	case a == "":
		return 1
	case b == "":
		return -1
	}
	as, bs := strings.Split(a, "."), strings.Split(b, ".")
	for i := range min(len(as), len(bs)) {
		an, aerr := strconv.ParseUint(as[i], 10, 64)
		bn, berr := strconv.ParseUint(bs[i], 10, 64)
		var order int
		switch {
		case aerr == nil && berr == nil:
			order = cmp.Compare(an, bn)
		case aerr == nil:
			order = -1
		case berr == nil:
			order = 1
		default:
			order = strings.Compare(as[i], bs[i])
		}
		if order != 0 {
			return order
		}
	}
	return cmp.Compare(len(as), len(bs))
}

// checkImageDowngrade refuses an image whose declared capabilityVersion is
// lower than the highest one that has been Ready on the data volume, or does
// not parse while there is a mark to compare with. Images without a declared
// capabilityVersion carry no version the operator can order, so they are
// never refused.
func checkImageDowngrade(dn *dingov1alpha1.DingoNode) error {
	highest := dn.Status.Image.HighestCapabilityVersion
	declared := dn.Spec.Image.CapabilityVersion
	if highest == "" || declared == "" || dn.Spec.Image.Digest == "" {
		return nil
	}
	order, ok := compareCapabilityVersions(declared, highest)
	if ok && order >= 0 {
		return nil
	}
	if allow := dn.Spec.Image.AllowDowngradeFrom; allow != "" {
		if same, ok := compareCapabilityVersions(allow, highest); ok &&
			same == 0 {
			return nil
		}
	}
	return &imageDowngradeError{
		declared: declared, highest: highest, unordered: !ok,
	}
}

// renderedCapability is the capabilityVersion a pod template rendered from dn
// runs, or "" when its image declares none the guard can use.
func renderedCapability(dn *dingov1alpha1.DingoNode) string {
	if dn.Spec.Image.Digest == "" {
		return ""
	}
	return dn.Spec.Image.CapabilityVersion
}

// setRenderedCapability records on sts the capabilityVersion of the pod
// template just rendered into it from dn. Only a write that applies the
// template may call it, so the record always describes the live template.
func setRenderedCapability(
	sts *appsv1.StatefulSet,
	dn *dingov1alpha1.DingoNode,
) {
	if version := renderedCapability(dn); version != "" {
		metav1.SetMetaDataAnnotation(
			&sts.ObjectMeta, resources.CapabilityVersionAnnotation, version,
		)
		return
	}
	delete(sts.Annotations, resources.CapabilityVersionAnnotation)
}

// recordLiveImage brings the mark up to date with the StatefulSet dn controls
// before the spec is judged against it. The spec may have changed since the
// last status write, or that write may not have reached the cache yet; the
// StatefulSet's own record of its template does not depend on either.
//
// It reports whether that StatefulSet is Ready on the image and
// capabilityVersion dn renders. That template was accepted when it was
// applied and nothing would roll, so it is not refused; this keeps a node
// Ready on a version that does not parse, which never lowers the mark,
// accepted once allowDowngradeFrom is removed.
func (r *DingoNodeReconciler) recordLiveImage(
	ctx context.Context,
	dn *dingov1alpha1.DingoNode,
) (bool, error) {
	sts := &appsv1.StatefulSet{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(dn), sts); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if !metav1.IsControlledBy(sts, dn) {
		return false, nil
	}
	ready := statefulSetReady(sts, desiredReplicas(dn))
	recordImageHighWater(dn, sts, ready)
	version := renderedCapability(dn)
	return ready && version != "" &&
		sts.Annotations[resources.CapabilityVersionAnnotation] == version &&
		resources.RunsImage(sts, dn), nil
}

// recordImageHighWater keeps status.image.highestCapabilityVersion in step
// with the StatefulSet. An image may migrate the data volume and then fail
// before it is Ready, so a template above the mark raises it as soon as it is
// applied. The version is the one the StatefulSet records for its live
// template, not the spec's, which may have moved on. A template rendered at a
// version below the mark passed the guard only through allowDowngradeFrom, so
// it lowers the mark, which ends the allowance, only once it is Ready.
//
// A StatefulSet written before that record existed is judged by the spec: it
// counts only while the template runs the image the spec renders, and lowers
// the mark only while the spec still allows the downgrade.
func recordImageHighWater(
	dn *dingov1alpha1.DingoNode,
	sts *appsv1.StatefulSet,
	ready bool,
) {
	highest := dn.Status.Image.HighestCapabilityVersion
	if live, ok := sts.Annotations[resources.CapabilityVersionAnnotation]; ok {
		// A mark that does not parse could never be compared, which would
		// end the guard for the node.
		if _, err := utilversion.ParseSemantic(live); err != nil {
			return
		}
		order, ok := compareCapabilityVersions(live, highest)
		if highest == "" || ok && order > 0 || ready && ok && order < 0 {
			dn.Status.Image.HighestCapabilityVersion = live
		}
		return
	}
	declared := renderedCapability(dn)
	if declared == "" || !resources.RunsImage(sts, dn) {
		return
	}
	if _, err := utilversion.ParseSemantic(declared); err != nil {
		return
	}
	order, ok := compareCapabilityVersions(declared, highest)
	if highest == "" || (ok && order > 0) ||
		(ready && ok && order < 0 && checkImageDowngrade(dn) == nil) {
		dn.Status.Image.HighestCapabilityVersion = declared
	}
}
