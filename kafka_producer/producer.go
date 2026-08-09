package producer

import (
	"log"
	"time"

	"github.com/ashish10677/kafka-avro/internal"
	"github.com/ashish10677/kafka-avro/models"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/avrov2"
)

func GetAvroSerialzier(client schemaregistry.Client) (*avrov2.Serializer, error) {
	return avrov2.NewSerializer(client, serde.ValueSerde, avrov2.NewSerializerConfig())
}

func Produce() {
	schemaRegistryClient, err := internal.GetSchemaRegistryClient()
	if err != nil {
		log.Fatalf("error: schema registry client: %v", err)
	}

	serializer, err := GetAvroSerialzier(schemaRegistryClient)
	if err != nil {
		log.Fatalf("error: avro serializer: %v", err)
	}

	order := models.Order{
		Id:       time.Now().Format("2006-01-02 15:04:05"),
		Item:     "Item-1",
		Quantity: 10,
		Price:    20.00,
	}

	payload, err := serializer.Serialize(models.Topic, &order)
	if err != nil {
		log.Fatalf("error: serialize: %v", err)
	}

	prd, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": internal.BootstrapServers,
		"client.id":         "orderProducer",
		"acks":              "all",
	})
	if err != nil {
		log.Fatalln(err)
	}

	deliveryCh := make(chan kafka.Event, 10)

	err = prd.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &models.Topic,
			Partition: kafka.PartitionAny,
		},
		Value: payload,
	}, deliveryCh)
	if err != nil {
		log.Fatalln(err)
	}
	defer prd.Close()
	prd.Flush(internal.Timeout)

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
