package sqsv2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/RichardKnop/machinery/v1/brokers/errs"
	"github.com/RichardKnop/machinery/v1/brokers/iface"
	"github.com/RichardKnop/machinery/v1/common"
	"github.com/RichardKnop/machinery/v1/config"
	"github.com/RichardKnop/machinery/v1/log"
	"github.com/RichardKnop/machinery/v1/tasks"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

const (
	maxAWSSQSDelay           = time.Minute * 15 // Max supported SQS delay is 15 min: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html
	maxAWSSQSWaitTimeSeconds = 20               // Max supported SQS long poll is 20s: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html
)

type SQSAPIV2 interface {
	AddPermission(ctx context.Context, params *awssqs.AddPermissionInput, optFns ...func(*awssqs.Options)) (*awssqs.AddPermissionOutput, error)
	ChangeMessageVisibility(ctx context.Context, params *awssqs.ChangeMessageVisibilityInput, optFns ...func(*awssqs.Options)) (*awssqs.ChangeMessageVisibilityOutput, error)
	ChangeMessageVisibilityBatch(ctx context.Context, params *awssqs.ChangeMessageVisibilityBatchInput, optFns ...func(*awssqs.Options)) (*awssqs.ChangeMessageVisibilityBatchOutput, error)
	CreateQueue(ctx context.Context, params *awssqs.CreateQueueInput, optFns ...func(*awssqs.Options)) (*awssqs.CreateQueueOutput, error)
	DeleteMessage(ctx context.Context, params *awssqs.DeleteMessageInput, optFns ...func(*awssqs.Options)) (*awssqs.DeleteMessageOutput, error)
	DeleteMessageBatch(ctx context.Context, params *awssqs.DeleteMessageBatchInput, optFns ...func(*awssqs.Options)) (*awssqs.DeleteMessageBatchOutput, error)
	DeleteQueue(ctx context.Context, params *awssqs.DeleteQueueInput, optFns ...func(*awssqs.Options)) (*awssqs.DeleteQueueOutput, error)
	GetQueueAttributes(ctx context.Context, params *awssqs.GetQueueAttributesInput, optFns ...func(*awssqs.Options)) (*awssqs.GetQueueAttributesOutput, error)
	GetQueueUrl(ctx context.Context, params *awssqs.GetQueueUrlInput, optFns ...func(*awssqs.Options)) (*awssqs.GetQueueUrlOutput, error)
	ListDeadLetterSourceQueues(ctx context.Context, params *awssqs.ListDeadLetterSourceQueuesInput, optFns ...func(*awssqs.Options)) (*awssqs.ListDeadLetterSourceQueuesOutput, error)
	ListQueueTags(ctx context.Context, params *awssqs.ListQueueTagsInput, optFns ...func(*awssqs.Options)) (*awssqs.ListQueueTagsOutput, error)
	ListQueues(ctx context.Context, params *awssqs.ListQueuesInput, optFns ...func(*awssqs.Options)) (*awssqs.ListQueuesOutput, error)
	PurgeQueue(ctx context.Context, params *awssqs.PurgeQueueInput, optFns ...func(*awssqs.Options)) (*awssqs.PurgeQueueOutput, error)
	ReceiveMessage(ctx context.Context, params *awssqs.ReceiveMessageInput, optFns ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error)
	RemovePermission(ctx context.Context, params *awssqs.RemovePermissionInput, optFns ...func(*awssqs.Options)) (*awssqs.RemovePermissionOutput, error)
	SendMessage(ctx context.Context, params *awssqs.SendMessageInput, optFns ...func(*awssqs.Options)) (*awssqs.SendMessageOutput, error)
	SendMessageBatch(ctx context.Context, params *awssqs.SendMessageBatchInput, optFns ...func(*awssqs.Options)) (*awssqs.SendMessageBatchOutput, error)
	SetQueueAttributes(ctx context.Context, params *awssqs.SetQueueAttributesInput, optFns ...func(*awssqs.Options)) (*awssqs.SetQueueAttributesOutput, error)
	TagQueue(ctx context.Context, params *awssqs.TagQueueInput, optFns ...func(*awssqs.Options)) (*awssqs.TagQueueOutput, error)
	UntagQueue(ctx context.Context, params *awssqs.UntagQueueInput, optFns ...func(*awssqs.Options)) (*awssqs.UntagQueueOutput, error)
}

// Broker represents a AWS SQS broker
// There are examples on: https://docs.aws.amazon.com/sdk-for-go/v1/developer-guide/sqs-example-create-queue.html
type Broker struct {
	common.Broker
	processingWG      sync.WaitGroup // use wait group to make sure task processing completes on interrupt signal
	receivingWG       sync.WaitGroup
	consumingMu       sync.Mutex // held by StartConsuming, so StopConsuming waits for it to finish
	stopReceivingChan chan int
	config            aws.Config
	service           SQSAPIV2
}

// ReceivedMessages contains the queue name that the received message was fetched from so that we can delete the message later
// Since machinery can fetch messages from multiple source queues now, we need to either embed the source queue name inside the
// message signature (which can be prone to errors), or use this.
type ReceivedMessages struct {
	Delivery *awssqs.ReceiveMessageOutput
	queue    *string
}

// New creates new Broker instance
func New(cnf *config.Config) iface.Broker {
	b := &Broker{Broker: common.NewBroker(cnf)}
	if cnf.SQS != nil && cnf.SQS.ClientV2 != nil {
		// Use provided *SQS client
		b.service = cnf.SQS.ClientV2
	} else {
		// Initialize a session that the SDK will use to load credentials from the shared credentials file, ~/.aws/credentials.
		// See details on: https://docs.aws.amazon.com/sdk-for-go/v1/developer-guide/configuring-sdk.html
		// Also, env AWS_REGION is also required
		cfg, _ := awscfg.LoadDefaultConfig(context.TODO())
		b.config = cfg
		b.service = awssqs.NewFromConfig(cfg)
	}

	return b
}

// StartConsuming enters a loop and waits for incoming messages
func (b *Broker) StartConsuming(consumerTag string, concurrency int, taskProcessor iface.TaskProcessor) (bool, error) {
	b.consumingMu.Lock()
	defer b.consumingMu.Unlock()

	// stops this call's receiving goroutine when StartConsuming returns, so a retry does not leave it holding messages
	consumeDone := make(chan struct{})
	defer close(consumeDone)

	b.Broker.StartConsuming(consumerTag, concurrency, taskProcessor)
	deliveries := make(chan *ReceivedMessages, concurrency)
	pool := make(chan struct{}, concurrency)

	// initialize worker pool with maxWorkers workers
	for i := 0; i < concurrency; i++ {
		pool <- struct{}{}
	}
	b.stopReceivingChan = make(chan int)
	b.receivingWG.Add(1)

	go func() {
		defer b.receivingWG.Done()
		defer b.releaseUnstarted(deliveries)

		log.INFO.Printf("[*] Waiting for messages on queue. To exit press CTRL+C\n")
		for {
			select {
			// A way to stop this goroutine from b.StopConsuming, or when this StartConsuming returns
			case <-b.GetStopChan():
				return
			case <-consumeDone:
				return
			case <-pool:
				qURL, ok := b.getQueueURLUnlessStopping(taskProcessor, consumeDone)
				if !ok {
					return
				}
				output, err := b.receiveMessage(qURL)
				if err == nil && len(output.Messages) > 0 {
					deliveries <- &ReceivedMessages{Delivery: output, queue: qURL}

				} else {
					//return back to pool right away
					pool <- struct{}{}
					if err != nil {
						log.ERROR.Printf("Queue consume error: %s", err)
					}

				}
			}

		}
	}()

	if err := b.consume(deliveries, concurrency, taskProcessor, pool); err != nil {
		select {
		// stopping anyway: finish the shutdown below rather than return before tasks finish
		case <-b.GetStopChan():
			log.ERROR.Printf("Queue consume error while stopping: %s", err)
		default:
			// not GetRetry(): a stop sets it false before closing the stop channel, and returning false
			// would skip the waits below. The retried call finds the stop and waits instead.
			return true, err
		}
	}

	// Waiting for any tasks being processed to finish
	b.processingWG.Wait()

	// Waiting for the receiving goroutine to finish its last receive and release unstarted messages
	b.receivingWG.Wait()

	return b.GetRetry(), nil
}

// StopConsuming quits the loop
func (b *Broker) StopConsuming() {
	b.Broker.StopConsuming()

	// Waiting for StartConsuming to return, so a task it starts during the stop is counted before processingWG.Wait
	b.consumingMu.Lock()
	defer b.consumingMu.Unlock()

	// Waiting for any tasks being processed to finish
	b.processingWG.Wait()

	// Waiting for the receiving goroutine to have stopped
	b.receivingWG.Wait()
}

// Publish places a new message on the default queue
func (b *Broker) Publish(ctx context.Context, signature *tasks.Signature) error {
	msg, err := json.Marshal(signature)
	if err != nil {
		return fmt.Errorf("JSON marshal error: %s", err)
	}

	// Check that signature.RoutingKey is set, if not switch to DefaultQueue
	b.AdjustRoutingKey(signature)

	MsgInput := &awssqs.SendMessageInput{
		MessageBody: aws.String(string(msg)),
		QueueUrl:    b.queueToURL(signature.RoutingKey),
	}

	// if this is a fifo queue, there needs to be some additional parameters.
	if strings.HasSuffix(signature.RoutingKey, ".fifo") {
		// Use Machinery's signature Task UUID as SQS Message Group ID.
		MsgDedupID := signature.UUID
		MsgInput.MessageDeduplicationId = aws.String(MsgDedupID)

		// Do not Use Machinery's signature Group UUID as SQS Message Group ID, instead use BrokerMessageGroupId
		MsgGroupID := signature.BrokerMessageGroupId
		if MsgGroupID == "" {
			return fmt.Errorf("please specify BrokerMessageGroupId attribute for task Signature when submitting a task to FIFO queue")
		}
		MsgInput.MessageGroupId = aws.String(MsgGroupID)
	}

	// Check the ETA signature field, if it is set and it is in the future,
	// and is not a fifo queue, set a delay in seconds for the task.
	if signature.ETA != nil && !strings.HasSuffix(signature.RoutingKey, ".fifo") {
		now := time.Now().UTC()
		delay := signature.ETA.Sub(now)
		if delay > 0 {
			if delay > maxAWSSQSDelay {
				return errors.New("Max AWS SQS delay exceeded")
			}
			MsgInput.DelaySeconds = int32(delay.Seconds())
		}
	}

	result, err := b.service.SendMessage(ctx, MsgInput)

	if err != nil {
		log.DEBUG.Printf("Error when sending a message: %v", err)
		return err

	}
	log.INFO.Printf("Sending a message successfully, the messageId is %v", *result.MessageId)
	return nil

}

// consume is a method which keeps consuming deliveries from a channel, until there is an error or a stop signal
func (b *Broker) consume(deliveries <-chan *ReceivedMessages, concurrency int, taskProcessor iface.TaskProcessor, pool chan struct{}) error {

	errorsChan := make(chan error)

	for {
		whetherContinue, err := b.consumeDeliveries(deliveries, concurrency, taskProcessor, pool, errorsChan)
		if err != nil {
			return err
		}
		if whetherContinue == false {
			return nil
		}
	}
}

// consumeOne is a method consumes a delivery. If a delivery was consumed successfully, it will be deleted from AWS SQS
func (b *Broker) consumeOne(sqsReceivedMsgs *ReceivedMessages, taskProcessor iface.TaskProcessor) error {
	delivery := sqsReceivedMsgs.Delivery
	if len(delivery.Messages) == 0 {
		log.ERROR.Printf("received an empty message, the delivery was %v", delivery)
		return fmt.Errorf("received empty message, the delivery is %+v", delivery)
	}

	sig := new(tasks.Signature)
	decoder := json.NewDecoder(strings.NewReader(*delivery.Messages[0].Body))
	decoder.UseNumber()
	if err := decoder.Decode(sig); err != nil {
		log.ERROR.Printf("unmarshal error. the delivery is %v", delivery)
		// if the unmarshal fails, remove the delivery from the queue
		if delErr := b.deleteOne(sqsReceivedMsgs); delErr != nil {
			log.ERROR.Printf("error when deleting the delivery. delivery is %v, Error=%s", delivery, delErr)
		}
		return err
	}
	if delivery.Messages[0].ReceiptHandle != nil {
		sig.SQSReceiptHandle = *delivery.Messages[0].ReceiptHandle
	}

	// If the task is not registered return an error
	// and leave the message in the queue
	if !b.IsTaskRegistered(sig.Name) {
		if sig.IgnoreWhenTaskNotRegistered {
			b.deleteOne(sqsReceivedMsgs)
		}
		return fmt.Errorf("task %s is not registered", sig.Name)
	}

	if sqsReceivedMsgs.queue != nil {
		queueName := b.urlToQueue(*(sqsReceivedMsgs.queue))
		sig.RoutingKey = *queueName
	}

	// Port changes from https://github.com/securitiai/machinery/pull/11 to sqs v2
	var attrs = map[string]*string{}
	for key, val := range delivery.Messages[0].Attributes {
		attrs[key] = aws.String(val)
	}
	sig.Attributes = attrs

	err := taskProcessor.Process(sig)
	if err != nil {
		// stop task deletion in case we want to send messages to dlq in sqs
		if err == errs.ErrStopTaskDeletion {
			return nil
		}
		return err
	}
	// Delete message after successfully consuming and processing the message
	if err = b.deleteOne(sqsReceivedMsgs); err != nil {
		log.ERROR.Printf("error when deleting the delivery. delivery is %v, Error=%s", delivery, err)
	}
	return err
}

// deleteOne is a method delete a delivery from AWS SQS
func (b *Broker) deleteOne(delivery *ReceivedMessages) error {
	qURL := delivery.queue

	_, err := b.service.DeleteMessage(context.TODO(), &awssqs.DeleteMessageInput{
		QueueUrl:      qURL,
		ReceiptHandle: delivery.Delivery.Messages[0].ReceiptHandle,
	})

	if err != nil {
		return err
	}
	return nil
}

// releaseUnstarted makes messages received but never started visible again soon,
// so they do not wait out the visibility timeout after the worker stops, then closes deliveries
func (b *Broker) releaseUnstarted(deliveries chan *ReceivedMessages) {
	for {
		select {
		case d := <-deliveries:
			b.releaseOne(d)
		default:
			close(deliveries)
			return
		}
	}
}

// releaseOne is a method that makes a delivery visible again in AWS SQS once receives already open
// at the stop have returned, so another stopping worker's open receive cannot take it
func (b *Broker) releaseOne(delivery *ReceivedMessages) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, msg := range delivery.Delivery.Messages {
		_, err := b.service.ChangeMessageVisibility(ctx, &awssqs.ChangeMessageVisibilityInput{
			QueueUrl:          delivery.queue,
			ReceiptHandle:     msg.ReceiptHandle,
			VisibilityTimeout: int32(b.receiveWaitSeconds() + 10),
		})
		if err != nil {
			log.ERROR.Printf("error when releasing message %s on %s, Error=%s", aws.ToString(msg.MessageId), aws.ToString(delivery.queue), err)
		}
	}
}

// defaultQueueURL is a method returns the default queue url
func (b *Broker) defaultQueueURL() *string {
	return b.queueToURL(b.GetConfig().DefaultQueue)
}

// receiveMessage is a method receives a message from specified queue url
func (b *Broker) receiveMessage(qURL *string) (*awssqs.ReceiveMessageOutput, error) {
	var waitTimeSeconds int
	var visibilityTimeout *int
	if b.GetConfig().SQS != nil {
		waitTimeSeconds = b.GetConfig().SQS.WaitTimeSeconds
		visibilityTimeout = b.GetConfig().SQS.VisibilityTimeout
	} else {
		waitTimeSeconds = 0
	}
	input := &awssqs.ReceiveMessageInput{
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameAll,
		},
		MessageAttributeNames: []string{
			string(types.QueueAttributeNameAll),
		},
		QueueUrl:            qURL,
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     int32(waitTimeSeconds),
	}
	if visibilityTimeout != nil {
		input.VisibilityTimeout = int32(*visibilityTimeout)
	}
	// bounded, because StopConsuming waits for an open receive to return
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(b.receiveWaitSeconds()+10)*time.Second)
	defer cancel()
	result, err := b.service.ReceiveMessage(ctx, input)
	if err != nil {
		return nil, err
	}
	return result, err
}

// receiveWaitSeconds returns how long a receive can wait for messages: the configured wait time,
// or the SQS maximum when it is unset, since the queue's own wait time then applies
func (b *Broker) receiveWaitSeconds() int {
	if b.GetConfig().SQS != nil && b.GetConfig().SQS.WaitTimeSeconds > 0 {
		return b.GetConfig().SQS.WaitTimeSeconds
	}
	return maxAWSSQSWaitTimeSeconds
}

// initializePool is a method which initializes concurrency pool
func (b *Broker) initializePool(pool chan struct{}, concurrency int) {
	for i := 0; i < concurrency; i++ {
		pool <- struct{}{}
	}
}

// consumeDeliveries is a method consuming deliveries from deliveries channel
func (b *Broker) consumeDeliveries(deliveries <-chan *ReceivedMessages, concurrency int, taskProcessor iface.TaskProcessor, pool chan struct{}, errorsChan chan error) (bool, error) {
	select {
	case err := <-errorsChan:
		return false, err
	case d, ok := <-deliveries:
		// closed by the receiving goroutine once stopping
		if !ok {
			return false, nil
		}
		// a delivery that arrives together with the stop is released, not started
		select {
		case <-b.GetStopChan():
			b.releaseOne(d)
			return false, nil
		default:
		}

		b.processingWG.Add(1)

		// Consume the task inside a goroutine so multiple tasks
		// can be processed concurrently
		go func() {

			err := b.consumeOne(d, taskProcessor)

			b.processingWG.Done()

			if err != nil {
				select {
				case errorsChan <- err:
				// consume may have returned once stopping, so do not block on errorsChan
				case <-b.GetStopChan():
					log.ERROR.Printf("error when consuming the delivery while stopping. Error=%s", err)
				}
			}

			if concurrency > 0 {
				// give worker back to pool
				pool <- struct{}{}
			}
		}()
	case <-b.GetStopChan():
		return false, nil
	}
	return true, nil
}

// continueReceivingMessages is a method returns a continue signal
func (b *Broker) continueReceivingMessages(qURL *string, deliveries chan *awssqs.ReceiveMessageOutput) (bool, error) {
	select {
	// A way to stop this goroutine from b.StopConsuming
	case <-b.stopReceivingChan:
		return false, nil
	default:
		output, err := b.receiveMessage(qURL)
		if err != nil {
			return true, err
		}
		if len(output.Messages) == 0 {
			return true, nil
		}
		go func() { deliveries <- output }()
	}
	return true, nil
}

// stopReceiving is a method sending a signal to stopReceivingChan
func (b *Broker) stopReceiving() {
	// Stop the receiving goroutine
	b.stopReceivingChan <- 1
}

// getQueueURL is a method returns that returns queueURL first by checking if custom queue was set and usign it
// otherwise using default queueName from config
func (b *Broker) getQueueURL(taskProcessor iface.TaskProcessor) *string {
	if customQueue := taskProcessor.CustomQueue(); customQueue != "" {
		return b.queueToURL(customQueue)
	}

	return b.defaultQueueURL()
}

// getQueueURLUnlessStopping returns the queue to receive from next, or false once stopping or consumeDone is closed.
// A custom queue handler can block until work shows up, so it must not hold up a stop.
func (b *Broker) getQueueURLUnlessStopping(taskProcessor iface.TaskProcessor, consumeDone <-chan struct{}) (*string, bool) {
	// the pool slot may have been picked over a stop that was ready at the same time
	if b.stopping(consumeDone) {
		return nil, false
	}

	qURLChan := make(chan *string, 1)
	go func() {
		qURLChan <- b.getQueueURL(taskProcessor)
	}()

	select {
	case qURL := <-qURLChan:
		// the handler may have returned after the stop: skip a long poll whose message would only be released
		return qURL, !b.stopping(consumeDone)
	case <-b.GetStopChan():
	case <-consumeDone:
	}
	return nil, false
}

// stopping reports whether the broker is stopping or consumeDone is closed
func (b *Broker) stopping(consumeDone <-chan struct{}) bool {
	select {
	case <-b.GetStopChan():
		return true
	case <-consumeDone:
		return true
	default:
		return false
	}
}

func (b *Broker) queueToURL(queue string) *string {
	return aws.String(b.GetConfig().Broker + "/" + queue)
}

func (b *Broker) urlToQueue(queue string) *string {
	parts := strings.Split(queue, "/")
	queueName := parts[len(parts)-1]
	return &queueName
}
