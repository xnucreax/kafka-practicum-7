package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/jsonschema"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
)

type AppParams struct {
	BootstrapServers  string
	Username          string
	Password          string
	TopicProducer     string
	TopicConsumer     string
	SSLCaLocation     string
	SchemaRegistryURL string
}

type Message struct {
	Id   string `json:"id"`
	Text string `json:"text"`
}

func main() {
	ctx := context.Background()

	mode := flag.String("mode", "", "run mode: producer or consumer")
	flag.Parse()
	if *mode != "producer" && *mode != "consumer" {
		log.Fatalf("--mode must be 'producer' or 'consumer'")
	}

	params := AppParams{
		BootstrapServers:  getEnv("KAFKA_BOOTSTRAP_SERVERS"),
		Username:          getEnv("KAFKA_USERNAME"),
		Password:          getEnv("KAFKA_PASSWORD"),
		TopicProducer:     getEnv("KAFKA_TOPIC_PRODUCER"),
		TopicConsumer:     getEnv("KAFKA_TOPIC_CONSUMER"),
		SSLCaLocation:     getEnv("KAFKA_SSL_CA_LOCATION"),
		SchemaRegistryURL: getEnv("KAFKA_SCHEMA_REGISTRY_URL"),
	}

	config := schemaregistry.NewConfigWithAuthentication(params.SchemaRegistryURL, params.Username, params.Password)
	config.SslCaLocation = params.SSLCaLocation
	client, err := schemaregistry.NewClient(config)
	if err != nil {
		log.Fatalf("failed to create schema registry client: %v\n", err)
	}

	g, ctx := errgroup.WithContext(ctx)

	switch *mode {
	case "producer":
		g.Go(func() error { return runProducer(ctx, params, client) })
	case "consumer":
		g.Go(func() error { return runConsumer(ctx, params, client) })
	}

	if err := g.Wait(); err != nil {
		log.Fatalf("error: %v\n", err)
	}
}

func getEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("required env var %s is not set", key)
	}
	return v
}

// Здесь в прошлом модуле мне ответили, что такая передача Params - антипаттерн. Так и не понял, почему (регулярно использую такое конфигурирование
func runProducer(ctx context.Context, params AppParams, client schemaregistry.Client) error {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": params.BootstrapServers,
		"security.protocol": "SASL_SSL",
		"sasl.mechanism":    "SCRAM-SHA-512",
		"sasl.username":     params.Username,
		"sasl.password":     params.Password,
		"ssl.ca.location":   params.SSLCaLocation,
	})
	if err != nil {
		return fmt.Errorf("failed to create producer: %w", err)
	}
	defer producer.Close()

	serializerConfig := jsonschema.NewSerializerConfig()
	serializerConfig.SubjectNameStrategyType = serde.TopicNameStrategyType
	serializerConfig.AutoRegisterSchemas = false
	serializerConfig.UseLatestVersion = true
	jsonSerializer, err := jsonschema.NewSerializer(client, serde.ValueSerde, serializerConfig)
	if err != nil {
		return fmt.Errorf("failed to create json serializer: %w", err)
	}

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}

		uuidStr := uuid.New().String()
		message := &Message{
			Id:   uuidStr,
			Text: "THIS IS UPPERCASE TEXT",
		}
		messageRaw, err := jsonSerializer.Serialize(params.TopicProducer, message)
		if err != nil {
			log.Printf("failed to serialize message: %v\n", err)
			continue
		}

		// Отправляем сообщение и передаем канал для ответа.
		deliveryChan := make(chan kafka.Event)
		if err = producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &params.TopicProducer, Partition: kafka.PartitionAny},
			Value:          messageRaw,
		}, deliveryChan); err != nil {
			log.Printf("failed to produce message: %v\n", err)
			close(deliveryChan)
			continue
		}

		// Ожидаем ответ.
		e := <-deliveryChan
		m, ok := e.(*kafka.Message)
		if !ok {
			// log.Printf("unexpected return type: %T\n", m)
		} else if m.TopicPartition.Error != nil {
			log.Printf("delivery failed: %v\n", m.TopicPartition.Error)
		} else {
			log.Printf("message delivered to topic %s [%d] at offset %v\n",
				*m.TopicPartition.Topic, m.TopicPartition.Partition, m.TopicPartition.Offset)
		}
		close(deliveryChan)
	}
}

// Здесь в прошлом модуле мне ответили, что такая передача Params - антипаттерн. Так и не понял, почему (регулярно использую такое конфигурирование)
func runConsumer(ctx context.Context, params AppParams, client schemaregistry.Client) error {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  params.BootstrapServers,
		"security.protocol":  "SASL_SSL",
		"group.id":           params.Username,
		"sasl.mechanism":     "SCRAM-SHA-512",
		"sasl.username":      params.Username,
		"sasl.password":      params.Password,
		"ssl.ca.location":    params.SSLCaLocation,
		"enable.auto.commit": "true",
	})
	if err != nil {
		return fmt.Errorf("failed to create consumer: %w", err)
	}
	defer consumer.Close()

	if err = consumer.SubscribeTopics([]string{params.TopicConsumer}, nil); err != nil {
		return fmt.Errorf("failed to subscribe: %w", err)
	}

	deserializerConfig := jsonschema.NewDeserializerConfig()
	deserializerConfig.SubjectNameStrategyType = serde.TopicNameStrategyType
	deserializerConfig.UseLatestVersion = true
	jsonDeserializer, err := jsonschema.NewDeserializer(client, serde.ValueSerde, deserializerConfig)
	if err != nil {
		return fmt.Errorf("failed to create json deserializer: %w", err)
	}

	log.Printf("consumer started\n")

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		event := consumer.Poll(500)
		if event == nil {
			continue
		}

		switch e := event.(type) {
		case *kafka.Message:
			value := Message{}
			if err = jsonDeserializer.DeserializeInto(*e.TopicPartition.Topic, e.Value, &value); err != nil {
				log.Printf("Failed to deserialize payload: %v\n", err)
			} else {
				log.Printf("message on %s: %+v\n", *e.TopicPartition.Topic, value)
			}
		case kafka.Error:
			log.Printf("error: %v: %v\n", e.Code(), e)
		default:
			// log.Printf("message skipped %v\n", e)
		}
	}
}
