package model

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// AccessLog represents a single access log entry.
type AccessLog struct {
	Timestamp time.Time `json:"timestamp"`
	IP        string    `json:"ip"`
	Method    string    `json:"method"`
	Path      string    `json:"path"`
	Status    int       `json:"status"`
}

type KafkaMessageID struct {
	Topic     string
	Partition int
	Offset    int64
}

type KafkaAccessLog struct {
	KafkaMessageID
	AccessLog
}

// Format returns the canonical log line: <timestamp> <ip> <method> <path> <status>
func (l AccessLog) Format() string {
	return fmt.Sprintf("%s %s %s %s %d",
		l.Timestamp.UTC().Format(time.RFC3339),
		l.IP,
		l.Method,
		l.Path,
		l.Status,
	)
}

// ParseAccessLog parses a log line in the canonical format.
func ParseAccessLog(line string) (AccessLog, error) {
	fields := strings.Fields(line)
	if len(fields) < 5 {
		return AccessLog{}, fmt.Errorf("invalid log format: expected 5 fields, got %d", len(fields))
	}

	ts, err := time.Parse(time.RFC3339, fields[0])
	if err != nil {
		return AccessLog{}, fmt.Errorf("invalid timestamp: %w", err)
	}

	status, err := strconv.Atoi(fields[4])
	if err != nil {
		return AccessLog{}, fmt.Errorf("invalid status: %w", err)
	}

	return AccessLog{
		Timestamp: ts,
		IP:        fields[1],
		Method:    fields[2],
		Path:      fields[3],
		Status:    status,
	}, nil
}
