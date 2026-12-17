package kafkautil

import (
	"time"

	"github.com/segmentio/kafka-go"
)

const ingestTimeHeader = "trade-ingested-at"

func IngestTimeHeaders(ingestedAt time.Time) []kafka.Header {
	if ingestedAt.IsZero() {
		return nil
	}
	return []kafka.Header{{Key: ingestTimeHeader, Value: []byte(ingestedAt.UTC().Format(time.RFC3339Nano))}}
}

func readIngestTime(headers []kafka.Header) time.Time {
	for _, header := range headers {
		if header.Key == ingestTimeHeader {
			at, err := time.Parse(time.RFC3339Nano, string(header.Value))
			if err == nil {
				return at
			}
		}
	}
	return time.Time{}
}
