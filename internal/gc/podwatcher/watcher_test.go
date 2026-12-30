/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package podwatcher

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

const (
	testNamespace = "default"
	testStsName   = "processor"
	testSelector  = "app.kubernetes.io/component=processor"
)

func readyPod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			Labels:    map[string]string{"app.kubernetes.io/component": "processor"},
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "processor", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
}

func testStatefulSet(replicas int32, readyReplicas int32) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      testStsName,
			Namespace: testNamespace,
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(replicas),
		},
		Status: appsv1.StatefulSetStatus{
			ReadyReplicas: readyReplicas,
		},
	}
}

func waitForLive(t *testing.T, ch <-chan map[string]bool) map[string]bool {
	t.Helper()
	select {
	case live := <-ch:
		return live
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for handler call")
		return nil
	}
}

func TestWatcher(t *testing.T) {
	t.Run("stable StatefulSet calls handler with ready pods", func(t *testing.T) {
		cs := fake.NewSimpleClientset(
			testStatefulSet(2, 2),
			readyPod("processor-0"),
			readyPod("processor-1"),
		)

		liveCh := make(chan map[string]bool, 10)
		w := &Watcher{
			clientset:        cs,
			namespace:        testNamespace,
			stsName:          testStsName,
			podLabelSelector: testSelector,
			handler:          func(live map[string]bool) { liveCh <- live },
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		go func() { _ = w.Run(ctx) }()

		live := waitForLive(t, liveCh)
		if len(live) != 2 {
			t.Fatalf("expected 2 live pods, got %d: %v", len(live), live)
		}
		if !live["processor-0"] || !live["processor-1"] {
			t.Fatalf("expected processor-0 and processor-1, got %v", live)
		}
	})

	t.Run("unstable StatefulSet does not call handler", func(t *testing.T) {
		cs := fake.NewSimpleClientset(
			testStatefulSet(3, 2), // 3 desired, only 2 ready
			readyPod("processor-0"),
			readyPod("processor-1"),
		)

		liveCh := make(chan map[string]bool, 10)
		w := &Watcher{
			clientset:        cs,
			namespace:        testNamespace,
			stsName:          testStsName,
			podLabelSelector: testSelector,
			handler:          func(live map[string]bool) { liveCh <- live },
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		go func() { _ = w.Run(ctx) }()

		select {
		case live := <-liveCh:
			t.Fatalf("handler should not be called when unstable, got %v", live)
		case <-time.After(500 * time.Millisecond):
			// Expected — handler not called.
		}
	})

	t.Run("scale up triggers handler with expanded set", func(t *testing.T) {
		sts := testStatefulSet(1, 1)
		cs := fake.NewSimpleClientset(
			sts,
			readyPod("processor-0"),
		)

		liveCh := make(chan map[string]bool, 10)
		w := &Watcher{
			clientset:        cs,
			namespace:        testNamespace,
			stsName:          testStsName,
			podLabelSelector: testSelector,
			handler:          func(live map[string]bool) { liveCh <- live },
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		go func() { _ = w.Run(ctx) }()

		// Wait for initial stable state (1 replica).
		waitForLive(t, liveCh)

		// Simulate scale up: add a pod and update STS to 2 replicas.
		_, err := cs.CoreV1().Pods(testNamespace).Create(ctx, readyPod("processor-1"), metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("failed to create pod: %v", err)
		}
		sts.Spec.Replicas = ptr.To(int32(2))
		sts.Status.ReadyReplicas = 2
		if _, err := cs.AppsV1().StatefulSets(testNamespace).Update(ctx, sts, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("failed to update sts: %v", err)
		}

		live := waitForLive(t, liveCh)
		if len(live) != 2 {
			t.Fatalf("expected 2 live pods after scale up, got %d: %v", len(live), live)
		}
		if !live["processor-0"] || !live["processor-1"] {
			t.Fatalf("expected processor-0 and processor-1, got %v", live)
		}
	})

	t.Run("scale down triggers handler with reduced set", func(t *testing.T) {
		sts := testStatefulSet(2, 2)
		cs := fake.NewSimpleClientset(
			sts,
			readyPod("processor-0"),
			readyPod("processor-1"),
		)

		liveCh := make(chan map[string]bool, 10)
		w := &Watcher{
			clientset:        cs,
			namespace:        testNamespace,
			stsName:          testStsName,
			podLabelSelector: testSelector,
			handler:          func(live map[string]bool) { liveCh <- live },
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		go func() { _ = w.Run(ctx) }()

		// Wait for initial stable state.
		waitForLive(t, liveCh)

		// Simulate scale down: update STS to 1 replica and delete processor-1.
		sts.Spec.Replicas = ptr.To(int32(1))
		sts.Status.ReadyReplicas = 1
		_, err := cs.AppsV1().StatefulSets(testNamespace).Update(ctx, sts, metav1.UpdateOptions{})
		if err != nil {
			t.Fatalf("failed to update sts: %v", err)
		}
		if err := cs.CoreV1().Pods(testNamespace).Delete(ctx, "processor-1", metav1.DeleteOptions{}); err != nil {
			t.Fatalf("failed to delete pod: %v", err)
		}

		live := waitForLive(t, liveCh)
		if len(live) != 1 {
			t.Fatalf("expected 1 live pod after scale down, got %d: %v", len(live), live)
		}
		if !live["processor-0"] {
			t.Fatalf("expected processor-0, got %v", live)
		}
	})
}

func TestLivePods(t *testing.T) {
	running := corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	waiting := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	terminated := corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}
	processor := func(state corev1.ContainerState) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: "processor", State: state}
	}
	sidecar := func(state corev1.ContainerState) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: "sidecar", State: state}
	}

	tests := []struct {
		name        string
		ready       corev1.ConditionStatus
		containers  []corev1.ContainerStatus
		terminating bool
		want        bool
	}{
		{name: "ready and running", ready: corev1.ConditionTrue, containers: []corev1.ContainerStatus{processor(running)}, want: true},
		{name: "unready but running", ready: corev1.ConditionFalse, containers: []corev1.ContainerStatus{processor(running)}, want: true},
		{name: "running with a terminated sidecar", ready: corev1.ConditionFalse, containers: []corev1.ContainerStatus{sidecar(terminated), processor(running)}, want: true},
		{name: "terminated with a running sidecar", ready: corev1.ConditionFalse, containers: []corev1.ContainerStatus{processor(terminated), sidecar(running)}, want: false},
		{name: "waiting to restart", ready: corev1.ConditionFalse, containers: []corev1.ContainerStatus{processor(waiting)}, want: false},
		{name: "terminated", ready: corev1.ConditionFalse, containers: []corev1.ContainerStatus{processor(terminated)}, want: false},
		{name: "not started", ready: corev1.ConditionFalse, want: false},
		{name: "terminating", ready: corev1.ConditionFalse, containers: []corev1.ContainerStatus{processor(running)}, terminating: true, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := readyPod("processor-0")
			pod.Status.Conditions[0].Status = tt.ready
			pod.Status.ContainerStatuses = tt.containers
			if tt.terminating {
				pod.DeletionTimestamp = ptr.To(metav1.Now())
			}
			w := &Watcher{
				clientset:        fake.NewSimpleClientset(pod),
				namespace:        testNamespace,
				podLabelSelector: testSelector,
			}

			live, err := w.LivePods(context.Background())
			if err != nil {
				t.Fatalf("LivePods() error = %v", err)
			}
			if got := live["processor-0"]; got != tt.want {
				t.Errorf("live = %v, want %v", got, tt.want)
			}
		})
	}
}
