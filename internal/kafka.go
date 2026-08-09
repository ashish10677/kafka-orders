package internal

import "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"

func GetSchemaRegistryClient() (schemaregistry.Client, error) {
	return schemaregistry.NewClient(schemaregistry.NewConfig(SchemaRegistryURL))
}
