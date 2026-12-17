package kafkautil

import (
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	ingestTimeHeader   = "trade-ingested-at"
	generateTimeHeader = "trade-generated-at"
)

func IngestTimeHeaders(ingestedAt time.Time) []kafka.Header {
	return timeHeader(ingestTimeHeader, ingestedAt)
}

func GenerateTimeHeaders(generatedAt time.Time) []kafka.Header {
	return timeHeader(generateTimeHeader, generatedAt)
}

func ReadGenerateTime(headers []kafka.Header) time.Time {
	return readTimeHeader(headers, generateTimeHeader)
}

func timeHeader(key string, at time.Time) []kafka.Header {
	if at.IsZero() {
		return nil
	}
	return []kafka.Header{{Key: key, Value: []byte(at.UTC().Format(time.RFC3339Nano))}}
}

func readIngestTime(headers []kafka.Header) time.Time {
	return readTimeHeader(headers, ingestTimeHeader)
}

func readTimeHeader(headers []kafka.Header, key string) time.Time {
	for _, header := range headers {
		if header.Key == key {
			at, err := time.Parse(time.RFC3339Nano, string(header.Value))
			if err == nil {
				return at
			}
		}
	}
	return time.Time{}
}
