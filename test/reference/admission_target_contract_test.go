//go:build admissiontarget

package main

import (
	"bytes"
	"context"
	"os/exec"
	"reflect"
	"testing"
	"time"
)

func TestAdmissionTargetContract(t *testing.T) {
	for _, tc := range scaleCases() {
		t.Run(tc.name, func(t *testing.T) {
			body := scaleReview(t, tc)
			want := checkedScaleReview(t, tc, scaleAdmissionOracle(t, body))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--admission-target")
			cmd.Stdin = bytes.NewReader(body)
			reply, err := cmd.Output()
			if err != nil {
				t.Fatalf("admission consumer: %v", err)
			}
			got := checkedScaleReview(t, tc, reply)
			if !reflect.DeepEqual(got, want) {
				t.Fatal("decoded admission response differs from controller-runtime")
			}
		})
	}
}
