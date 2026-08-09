package consumer

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ashish10677/kafka-avro/internal"
	"github.com/ashish10677/kafka-avro/models"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/avrov2"
)

func Consume() {
	schemaRegistryClient, err := internal.GetSchemaRegistryClient()
	if err != nil {
		log.Fatalf("error: schema registry client: %v", err)
	}

	deserializer, err := avrov2.NewDeserializer(schemaRegistryClient, serde.ValueSerde, avrov2.NewDeserializerConfig())
	if err != nil {
		log.Fatalf("error: avro deserializer: %v", err)
	}

	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": internal.BootstrapServers,
		"group.id":          "orderConsumer_new",
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		log.Fatalf("error: kafka consumer: %v", err)
	}

	defer consumer.Close()

	subErr := consumer.SubscribeTopics([]string{models.Topic}, nil)
	if subErr != nil {
		log.Fatalf("error: subscribing to topic: %v", subErr)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runConsumerLoop(ctx, consumer, deserializer)
	}()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	log.Println("Received termination signal. Exiting...")
	cancel()
	<-done
}

func runConsumerLoop(ctx context.Context, consumer *kafka.Consumer, deserializer *avrov2.Deserializer) {
	var order models.Order
	for {
		select {
		case <-ctx.Done():
			log.Println("Context cancelled. Exiting consumer loop.")
			return
		default:
			msg, err := consumer.ReadMessage(time.Second * 1)
			if err != nil {
				if kerr, ok := err.(kafka.Error); ok && kerr.Code() == kafka.ErrTimedOut {
					continue
				}
				log.Printf("error: reading message: %v", err)
				continue
			}
			err = deserializer.DeserializeInto(models.Topic, msg.Value, &order)
			if err != nil {
				log.Printf("error: deserializing message: %v", err)
				continue
			}
			log.Printf("Consumed message: %v", order)
		}
	}
}
