package main

import (
	"log"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/avrov2"
)

func GetSchemaRegistryClient(url string) (schemaregistry.Client, error) {
	return schemaregistry.NewClient(schemaregistry.NewConfig(url))
}

func GetAvroSerialzier(client schemaregistry.Client) (*avrov2.Serializer, error) {
	return avrov2.NewSerializer(client, serde.ValueSerde, avrov2.NewSerializerConfig())
}

func main() {
	schemaRegistryClient, err := GetSchemaRegistryClient("http://localhost:8081")
	if err != nil {
		log.Fatalf("error: schema registry client: %v", err)
	}

	serializer, err := GetAvroSerialzier(schemaRegistryClient)
	if err != nil {
		log.Fatalf("error: avro serializer: %v", err)
	}

	order := Order{
		Id:       "1",
		Item:     "Item-1",
		Quantity: 10,
		Price:    20.00,
	}

	payload, err := serializer.Serialize(topic, &order)
	if err != nil {
		log.Fatalf("error: serialize: %v", err)
	}

	prd, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:29092",
		"client.id":         "orderProducer",
		"acks":              "all",
	})
	if err != nil {
		log.Fatalln(err)
	}

	deliveryCh := make(chan kafka.Event, 10)

	err = prd.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &topic,
			Partition: kafka.PartitionAny,
		},
		Value: payload,
	}, deliveryCh)
	if err != nil {
		log.Fatalln(err)
	}
	defer prd.Close()
	prd.Flush(5000)

	val := <-deliveryCh
	m := val.(*kafka.Message)
	if m.TopicPartition.Error != nil {
		log.Printf("Delivery failed: %v", m.TopicPartition.Error)
	} else {
		log.Printf("Delivered message to topic %s [%d] at offset %v",
			*m.TopicPartition.Topic,
			m.TopicPartition.Partition,
			m.TopicPartition.Offset)
	}
}
