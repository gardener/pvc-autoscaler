// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package ownership

import (
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gardener/pvc-autoscaler/api/autoscaling/v1alpha1"
)

// Controller returns the single [v1alpha1.PersistentVolumeClaimAutoscaler] that
// should autoscale a PersistentVolumeClaim claimed by more than one of them.
func Controller(owners []*v1alpha1.PersistentVolumeClaimAutoscaler) *v1alpha1.PersistentVolumeClaimAutoscaler {
	var controller *v1alpha1.PersistentVolumeClaimAutoscaler
	for _, owner := range owners {
		if controller == nil || Stronger(owner, controller) {
			controller = owner
		}
	}

	return controller
}

// Stronger reports whether a [v1alpha1.PersistentVolumeClaimAutoscaler] should be preferred over another
// for a contested PersistentVolumeClaim.
func Stronger(a, b *v1alpha1.PersistentVolumeClaimAutoscaler) bool {
	aTime := a.GetCreationTimestamp()
	bTime := b.GetCreationTimestamp()
	if !aTime.Equal(&bTime) {
		return aTime.Before(&bTime)
	}

	return client.ObjectKeyFromObject(a).String() < client.ObjectKeyFromObject(b).String()
}
