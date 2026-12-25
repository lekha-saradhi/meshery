package models

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	broker "github.com/meshery/meshkit/broker"
	meshsyncmodel "github.com/meshery/meshsync/pkg/model"
)

func TestMeshsyncConcurrentPauseAndRegistration(t *testing.T) {
	const iterations = 20

	testBroker := &testMeshsyncBroker{}
	mh := newTestMeshsyncHandler(t, testBroker, nil)
	mh.dbHandler.Mutex = &sync.Mutex{}

	db := mh.dbHandler.DB
	if err := db.AutoMigrate(
		&meshsyncmodel.KubernetesResource{},
		&meshsyncmodel.KubernetesResourceObjectMeta{},
		&meshsyncmodel.KubernetesKeyValue{},
		&meshsyncmodel.KubernetesResourceSpec{},
		&meshsyncmodel.KubernetesResourceStatus{},
	); err != nil {
		t.Fatalf("migration failed: %v", err)
	}

	queue := GetMeshSyncRegistrationQueue()
	if len(queue.RegChan) != 0 {
		t.Fatalf("queue is not empty: %d", len(queue.RegChan))
	}

	makeResource := func(kind, name string) meshsyncmodel.KubernetesResource {
		return meshsyncmodel.KubernetesResource{
			APIVersion: "v1",
			Kind:       kind,
			ClusterID:  "race-test-cluster",
			KubernetesResourceMeta: &meshsyncmodel.KubernetesResourceObjectMeta{
				Name:      name,
				Namespace: "default",
			},
		}
	}

	registrationsDone := make(chan struct{})
	pauseDone := make(chan struct{})
	consumerDone := make(chan error, 1)

	var stopOnce sync.Once
	stopPause := func() {
		stopOnce.Do(func() {
			close(registrationsDone)
		})
	}
	defer stopPause()

	consumerStop := make(chan struct{})
	defer close(consumerStop)

	go func() {
		defer close(pauseDone)
		for {
			select {
			case <-registrationsDone:
				return
			default:
				mh.PauseSubscriptions()
				mh.ResumeSubscriptions()
				runtime.Gosched()
			}
		}
	}()

	go func() {
		counts := map[string]int{}
		timer := time.NewTimer(10 * time.Second)
		defer timer.Stop()

		for i := 0; i < iterations*2; i++ {
			select {
			case item := <-queue.RegChan:
				counts[item.Obj.Kind]++

			case <-timer.C:
				consumerDone <- fmt.Errorf(
					"timeout: Pod=%d Service=%d",
					counts["Pod"], counts["Service"],
				)
				return

			case <-consumerStop:
				return
			}

		}

		if counts["Pod"] != iterations || counts["Service"] != iterations {
			consumerDone <- fmt.Errorf(
				"unexpected counts: Pod=%d Service=%d",
				counts["Pod"], counts["Service"],
			)
			return
		}
		consumerDone <- nil
	}()

	for i := 0; i < iterations; i++ {
		eventResource := makeResource("Pod", fmt.Sprintf("event-%d", i))
		event := &broker.Message{
			EventType: broker.Add,
			Object:    eventResource,
		}

		if err := mh.meshsyncEventsAccumulator(event); err != nil {
			t.Fatalf("event iteration %d: %v", i, err)
		}

		storeResource := makeResource("Service", fmt.Sprintf("store-%d", i))
		if err := mh.persistStoreUpdate(&storeResource); err != nil {
			t.Fatalf("store iteration %d: %v", i, err)
		}

		runtime.Gosched()
	}

	stopPause()
	<-pauseDone

	if err := <-consumerDone; err != nil {
		t.Fatal(err)
	}
}
