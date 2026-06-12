package kafkautil

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

const defaultTopicTimeout = 10 * time.Second

func SplitCSV(value string) []string {
	parts := strings.Split(value, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func EnsureTopic(ctx context.Context, brokers []string, topic string, partitions int, replicationFactor int) error {
	if len(brokers) == 0 {
		return fmt.Errorf("kafka brokers must not be empty")
	}
	if topic == "" {
		return fmt.Errorf("kafka topic must not be empty")
	}
	if partitions <= 0 {
		partitions = 1
	}
	if replicationFactor <= 0 {
		replicationFactor = 1
	}

	ctx, cancel := context.WithTimeout(ctx, defaultTopicTimeout)
	defer cancel()

	client := &kafka.Client{
		Addr:    kafka.TCP(brokers...),
		Timeout: defaultTopicTimeout,
	}

	if err := createTopic(ctx, client, topic, partitions, replicationFactor); err != nil {
		return err
	}

	return ensurePartitions(ctx, client, topic, partitions)
}

func createTopic(ctx context.Context, client *kafka.Client, topic string, partitions int, replicationFactor int) error {
	res, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Topics: []kafka.TopicConfig{
			{
				Topic:             topic,
				NumPartitions:     partitions,
				ReplicationFactor: replicationFactor,
			},
		},
	})
	if err != nil {
		return fmt.Errorf("create kafka topic %q: %w", topic, err)
	}

	if topicErr := res.Errors[topic]; topicErr != nil && !errors.Is(topicErr, kafka.TopicAlreadyExists) {
		return fmt.Errorf("create kafka topic %q: %w", topic, topicErr)
	}

	return nil
}

func ensurePartitions(ctx context.Context, client *kafka.Client, topic string, desired int) error {
	current, err := topicPartitionCount(ctx, client, topic)
	if err != nil {
		return err
	}
	if current >= desired {
		return nil
	}

	res, err := client.CreatePartitions(ctx, &kafka.CreatePartitionsRequest{
		Topics: []kafka.TopicPartitionsConfig{
			{
				Name:  topic,
				Count: int32(desired),
			},
		},
	})
	if err != nil {
		return fmt.Errorf("increase kafka topic %q partitions to %d: %w", topic, desired, err)
	}

	if topicErr := res.Errors[topic]; topicErr != nil {
		return fmt.Errorf("increase kafka topic %q partitions to %d: %w", topic, desired, topicErr)
	}

	return nil
}

func topicPartitionCount(ctx context.Context, client *kafka.Client, topic string) (int, error) {
	res, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return 0, fmt.Errorf("read kafka topic %q metadata: %w", topic, err)
	}

	for _, t := range res.Topics {
		if t.Name == topic {
			if t.Error != nil {
				return 0, fmt.Errorf("read kafka topic %q metadata: %w", topic, t.Error)
			}
			return len(t.Partitions), nil
		}
	}

	return 0, fmt.Errorf("kafka topic %q not found after create", topic)
}
