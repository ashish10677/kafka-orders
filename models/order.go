package models

var Topic = "orders"

type Order struct {
	Id       string  `avro:"id"`
	Item     string  `avro:"item"`
	Quantity int     `avro:"quantity"`
	Price    float32 `avro:"price"`
}
