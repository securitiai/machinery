package sqsv2

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/RichardKnop/machinery/v1/brokers/iface"
	"github.com/RichardKnop/machinery/v1/config"
	"github.com/RichardKnop/machinery/v1/tasks"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const shutdownTestTask = "shutdown_test_task"

// shutdownSQS hands out one message per entry in messages, then returns empty receives.
// A released message can be received again, as in SQS.
// When holdReceive is set, the receive that returns the message blocks until it is closed,
// simulating a long poll that is still open when the worker stops.
type shutdownSQS struct {
	SQSAPIV2
	mu           sync.Mutex
	messages     []types.Message
	inFlight     map[string]types.Message
	holdReceive  chan struct{}
	receiving    chan struct{}
	deleted      []string
	released     []string
	releaseDelay int32
}

func (f *shutdownSQS) ReceiveMessage(_ context.Context, _ *awssqs.ReceiveMessageInput, _ ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	f.mu.Lock()
	if len(f.messages) == 0 {
		f.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
		return &awssqs.ReceiveMessageOutput{}, nil
	}
	msg := f.messages[0]
	f.messages = f.messages[1:]
	if f.inFlight == nil {
		f.inFlight = map[string]types.Message{}
	}
	f.inFlight[*msg.ReceiptHandle] = msg
	f.mu.Unlock()

	if f.holdReceive != nil {
		close(f.receiving)
		<-f.holdReceive
	}
	return &awssqs.ReceiveMessageOutput{Messages: []types.Message{msg}}, nil
}

func (f *shutdownSQS) DeleteMessage(_ context.Context, in *awssqs.DeleteMessageInput, _ ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, *in.ReceiptHandle)
	return &awssqs.DeleteMessageOutput{}, nil
}

func (f *shutdownSQS) ChangeMessageVisibility(_ context.Context, in *awssqs.ChangeMessageVisibilityInput, _ ...func(*awssqs.Options)) (*awssqs.ChangeMessageVisibilityOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// only releases change visibility here; the fake makes the message receivable again without the delay
	f.released = append(f.released, *in.ReceiptHandle)
	f.releaseDelay = in.VisibilityTimeout
	f.messages = append(f.messages, f.inFlight[*in.ReceiptHandle])
	return &awssqs.ChangeMessageVisibilityOutput{}, nil
}

func (f *shutdownSQS) calls() (deleted, released []string, releaseDelay int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.deleted...), append([]string(nil), f.released...), f.releaseDelay
}

// blockingTaskProcessor signals started when Process begins, then blocks until finish is closed.
type blockingTaskProcessor struct {
	started  chan struct{}
	finish   chan struct{}
	err      error
	mu       sync.Mutex
	finished int
}

func (p *blockingTaskProcessor) Process(_ *tasks.Signature) error {
	close(p.started)
	<-p.finish
	p.mu.Lock()
	p.finished++
	p.mu.Unlock()
	return p.err
}

func (p *blockingTaskProcessor) CustomQueue() string { return "" }

func (p *blockingTaskProcessor) finishedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.finished
}

func newBlockingTaskProcessor(err error) *blockingTaskProcessor {
	return &blockingTaskProcessor{started: make(chan struct{}), finish: make(chan struct{}), err: err}
}

// blockingQueueTaskProcessor has a custom queue handler that blocks until work shows up, like a QoS scheduler.
type blockingQueueTaskProcessor struct {
	blockingTaskProcessor
	handlerCalled chan struct{}
}

func (p *blockingQueueTaskProcessor) CustomQueue() string {
	close(p.handlerCalled)
	select {}
}

func newShutdownTestBroker(svc SQSAPIV2) *Broker {
	b := New(&config.Config{Broker: "https://sqs.foo.amazonaws.com.cn", DefaultQueue: "test_queue", SQS: &config.SQSConfig{}}).(*Broker)
	b.service = svc
	b.SetRegisteredTaskNames([]string{shutdownTestTask})
	return b
}

func newShutdownTestMessage(t *testing.T, receiptHandle, taskName string) types.Message {
	body, err := json.Marshal(&tasks.Signature{UUID: receiptHandle, Name: taskName})
	if err != nil {
		t.Fatal(err)
	}
	return types.Message{Body: aws.String(string(body)), ReceiptHandle: aws.String(receiptHandle)}
}

// startConsuming runs StartConsuming in the background and reports when it returns.
func startConsuming(b *Broker, taskProcessor iface.TaskProcessor) chan error {
	done := make(chan error, 1)
	go func() {
		_, err := b.StartConsuming("test", 1, taskProcessor)
		done <- err
	}()
	return done
}

// stopConsuming runs StopConsuming in the background, as the worker's signal handler does,
// and returns once the stop has been signalled.
func stopConsuming(b *Broker) chan struct{} {
	done := make(chan struct{})
	go func() {
		b.StopConsuming()
		close(done)
	}()
	<-b.GetStopChan()
	return done
}

func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitForConsume(t *testing.T, startDone <-chan error) {
	t.Helper()
	select {
	case err := <-startDone:
		if err != nil {
			t.Fatalf("StartConsuming returned error: %s", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for StartConsuming to return")
	}
}

func Test_StopConsuming_waitsForRunningTask(t *testing.T) {
	svc := &shutdownSQS{messages: []types.Message{newShutdownTestMessage(t, "running", shutdownTestTask)}}
	b := newShutdownTestBroker(svc)
	taskProcessor := newBlockingTaskProcessor(nil)

	startDone := startConsuming(b, taskProcessor)
	waitFor(t, taskProcessor.started, "the task to start")
	stopDone := stopConsuming(b)

	select {
	case <-startDone:
		t.Fatal("StartConsuming returned while the task was still running")
	case <-stopDone:
		t.Fatal("StopConsuming returned while the task was still running")
	case <-time.After(200 * time.Millisecond):
	}

	close(taskProcessor.finish)
	waitForConsume(t, startDone)
	waitFor(t, stopDone, "StopConsuming to return")

	deleted, released, _ := svc.calls()
	if taskProcessor.finishedCount() != 1 || len(deleted) != 1 || deleted[0] != "running" {
		t.Fatalf("want the running task finished and deleted, got finished=%d deleted=%v", taskProcessor.finishedCount(), deleted)
	}
	if len(released) != 0 {
		t.Fatalf("want nothing released, got %v", released)
	}
}

func Test_StopConsuming_releasesMessageReceivedWhileStopping(t *testing.T) {
	svc := &shutdownSQS{
		messages:    []types.Message{newShutdownTestMessage(t, "unstarted", shutdownTestTask)},
		holdReceive: make(chan struct{}),
		receiving:   make(chan struct{}),
	}
	b := newShutdownTestBroker(svc)
	taskProcessor := newBlockingTaskProcessor(nil)

	startDone := startConsuming(b, taskProcessor)
	waitFor(t, svc.receiving, "the receive to start")
	stopDone := stopConsuming(b)

	select {
	case <-startDone:
		t.Fatal("StartConsuming returned before the open receive finished")
	case <-stopDone:
		t.Fatal("StopConsuming returned before the open receive finished")
	case <-time.After(200 * time.Millisecond):
	}
	close(svc.holdReceive)

	waitForConsume(t, startDone)
	waitFor(t, stopDone, "StopConsuming to return")

	deleted, released, releaseDelay := svc.calls()
	if len(released) != 1 || released[0] != "unstarted" {
		t.Fatalf("want the unstarted message released, got %v", released)
	}
	// visible again once receives open at the stop (up to the 20s maximum wait) have returned
	if releaseDelay != 30 {
		t.Fatalf("want the release delayed 30s, got %ds", releaseDelay)
	}
	if taskProcessor.finishedCount() != 0 || len(deleted) != 0 {
		t.Fatalf("want the unstarted message not processed, got finished=%d deleted=%v", taskProcessor.finishedCount(), deleted)
	}
}

func Test_StopConsuming_doesNotHangOnTaskErrorWhileStopping(t *testing.T) {
	svc := &shutdownSQS{messages: []types.Message{newShutdownTestMessage(t, "failing", shutdownTestTask)}}
	b := newShutdownTestBroker(svc)
	taskProcessor := newBlockingTaskProcessor(errors.New("task failed"))

	startDone := startConsuming(b, taskProcessor)
	waitFor(t, taskProcessor.started, "the task to start")
	stopDone := stopConsuming(b)

	close(taskProcessor.finish)
	waitForConsume(t, startDone)
	waitFor(t, stopDone, "StopConsuming to return")
}

func Test_StopConsuming_doesNotWaitForBlockedQueueHandler(t *testing.T) {
	b := newShutdownTestBroker(&shutdownSQS{})
	taskProcessor := &blockingQueueTaskProcessor{handlerCalled: make(chan struct{})}

	startDone := startConsuming(b, taskProcessor)
	waitFor(t, taskProcessor.handlerCalled, "the queue handler to be called")
	stopDone := stopConsuming(b)

	waitForConsume(t, startDone)
	waitFor(t, stopDone, "StopConsuming to return")
}

func Test_StartConsumingRetry_leavesNoMessageWithOldReceiver(t *testing.T) {
	svc := &shutdownSQS{messages: []types.Message{
		newShutdownTestMessage(t, "unregistered", "unregistered_task"),
		newShutdownTestMessage(t, "next", shutdownTestTask),
	}}
	b := newShutdownTestBroker(svc)
	taskProcessor := newBlockingTaskProcessor(nil)
	close(taskProcessor.finish)

	// the unregistered task makes StartConsuming return with an error, as before a worker retry
	if _, err := b.StartConsuming("test", 1, taskProcessor); err == nil {
		t.Fatal("want StartConsuming to return the unregistered task error")
	}

	// the retried StartConsuming must get "next", even if the first call's receiving goroutine received it
	startDone := startConsuming(b, taskProcessor)
	waitFor(t, taskProcessor.started, "the retried StartConsuming to process the next message")
	stopDone := stopConsuming(b)

	waitForConsume(t, startDone)
	waitFor(t, stopDone, "StopConsuming to return")

	deleted, _, _ := svc.calls()
	if len(deleted) != 1 || deleted[0] != "next" {
		t.Fatalf("want the next message processed and deleted, got %v", deleted)
	}
}
