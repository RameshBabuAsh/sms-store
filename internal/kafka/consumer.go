package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"sms-store/internal/models"
	"sms-store/internal/service"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
	svc    *service.SMSService
	topic  string
}

// SmsEvent models the JSON payload produced by the Java service.
// Java's SmsService created a SmsRequest(mobileNumber, message) — Jackson will likely
// serialize field names like mobileNumber and message (camelCase).
type SmsEvent struct {
	MobileNumber string `json:"mobileNumber"`
	Message      string `json:"message"`
}

func NewConsumer(brokers []string, topic, groupID string, svc *service.SMSService) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   brokers,
		GroupID:   groupID,
		Topic:     topic,
		MinBytes:  10e3, // 10KB
		MaxBytes:  10e6, // 10MB
	})
	return &Consumer{
		reader: r,
		svc:    svc,
		topic:  topic,
	}
}

func (c *Consumer) Start(ctx context.Context) {
	log.Printf("kafka consumer starting, topic=%s", c.topic)
	go func() {
		for {
			// FetchMessage is a blocking call — will return when a message arrives or ctx is cancelled
			m, err := c.reader.FetchMessage(ctx)
			if err != nil {
				// if context is done — exit
				if ctx.Err() != nil {
					log.Printf("kafka consumer context closed: %v", ctx.Err())
					return
				}
				log.Printf("kafka fetch error: %v", err)
				time.Sleep(time.Second)
				continue
			}

			// Process message
			var ev SmsEvent
			if err := json.Unmarshal(m.Value, &ev); err != nil {
				log.Printf("failed to unmarshal kafka message: %v; msg=%s", err, string(m.Value))
				// commit and continue (or move to DLQ in real systems)
				if err := c.reader.CommitMessages(ctx, m); err != nil {
					log.Printf("failed to commit message: %v", err)
				}
				continue
			}

			// Build SMSRecord - note: assignment: using MobileNumber as user_id
			rec := models.SMSRecord{
				UserID:      ev.MobileNumber, // if you have a user lookup, replace this
				PhoneNumber: ev.MobileNumber,
				Message:     ev.Message,
				Status:      "RECEIVED",
				CreatedAt:   time.Now().UTC(),
			}

			if _, err := c.svc.SaveSMS(ctx, rec); err != nil {
				log.Printf("failed to save sms record for mobile=%s : %v", ev.MobileNumber, err)
				// Do not commit so message can be retried, or log to dead letter queue
				time.Sleep(time.Second)
				continue
			}

			// Commit offset after successful processing
			if err := c.reader.CommitMessages(ctx, m); err != nil {
				log.Printf("failed to commit message: %v", err)
			} else {
				log.Printf("processed kafka message for mobile=%s partition=%d offset=%d", ev.MobileNumber, m.Partition, m.Offset)
			}
		}
	}()
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
