package main

import (
	"encoding/binary"
	"log"
	"os"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/linkedin/goavro/v2"
)

const (
	SCHEMA_FILE = "schemas/order.avsc"
)

func main() {
	topic := "orders"
	schemaString, err := os.ReadFile(SCHEMA_FILE)
	if err != nil {
		log.Fatalln(err)
	}
	codec, err := goavro.NewCodec(string(schemaString))
	if err != nil {
		log.Fatalln(err)
	}

	prd, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:29092",
		"client.id":         "orderProducer",
		"acks":              "all",
	})
	if err != nil {
		log.Fatalln(err)
	}

	order := map[string]interface{}{
		"id":       "1",
		"item":     "Item-1",
		"quantity": 10,
		"price":    20.00,
	}

	header := make([]byte, 5)
	header[0] = 0x00
	binary.BigEndian.PutUint32(header[1:], 1)

	bin, err := codec.BinaryFromNative(nil, order)
	if err != nil {
		log.Fatalln(err)
	}
	payload := append(header, bin...)

	prd.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &topic,
			Partition: kafka.PartitionAny,
		},
		Value: payload,
	}, nil)
	prd.Flush(5000)
}
