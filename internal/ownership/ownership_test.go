// SPDX-FileCopyrightText: Contributors to the Gardener project
//
// SPDX-License-Identifier: Apache-2.0

package ownership_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gardener/pvc-autoscaler/api/autoscaling/v1alpha1"
	"github.com/gardener/pvc-autoscaler/internal/ownership"
)

func pvcaWith(name string, created time.Time) *v1alpha1.PersistentVolumeClaimAutoscaler {
	return &v1alpha1.PersistentVolumeClaimAutoscaler{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "default",
			Name:              name,
			CreationTimestamp: metav1.NewTime(created),
		},
	}
}

var _ = Describe("Ownership", func() {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	Context("#Controller", func() {
		It("should return nil when there are no owners", func() {
			Expect(ownership.Controller(nil)).To(BeNil())
		})

		It("should prefer the oldest PVCA regardless of order or name", func() {
			older := pvcaWith("bbb-older", t0)
			newer := pvcaWith("aaa-newer", t0.Add(time.Hour))

			Expect(ownership.Controller([]*v1alpha1.PersistentVolumeClaimAutoscaler{newer, older})).To(BeIdenticalTo(older))
			Expect(ownership.Controller([]*v1alpha1.PersistentVolumeClaimAutoscaler{older, newer})).To(BeIdenticalTo(older))
		})

		It("should break ties by namespaced name when timestamps are equal", func() {
			a := pvcaWith("aaa", t0)
			b := pvcaWith("bbb", t0)

			Expect(ownership.Controller([]*v1alpha1.PersistentVolumeClaimAutoscaler{b, a})).To(BeIdenticalTo(a))
			Expect(ownership.Controller([]*v1alpha1.PersistentVolumeClaimAutoscaler{a, b})).To(BeIdenticalTo(a))
		})
	})

	Context("#Stronger", func() {
		It("should rank the older creationTimestamp first", func() {
			older := pvcaWith("zzz", t0)
			newer := pvcaWith("aaa", t0.Add(time.Minute))

			Expect(ownership.Stronger(older, newer)).To(BeTrue())
			Expect(ownership.Stronger(newer, older)).To(BeFalse())
		})

		It("should rank the lower namespaced name first when timestamps are equal", func() {
			a := pvcaWith("aaa", t0)
			b := pvcaWith("bbb", t0)

			Expect(ownership.Stronger(a, b)).To(BeTrue())
			Expect(ownership.Stronger(b, a)).To(BeFalse())
		})
	})
})
