package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type Item struct {
	ProductID string  `json:"product_id"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
}

type Order struct {
	OrderID    string  `json:"order_id"`
	UserID     string  `json:"user_id"`
	Items      []Item  `json:"items"`
	TotalPrice float64 `json:"total_price"`
}

func main() {
	if len(os.Args) < 2 {
		log.Fatalf("Использование:\n  go run kafka.go consumer <bootstrap-servers> <group> <topic>\n  go run kafka.go producer <bootstrap-servers> <topic>\n")
	}

	mode := os.Args[1]

	switch mode {
	case "consumer":
		if len(os.Args) != 5 {
			log.Fatal("Использование: go run kafka.go consumer <servers> <group> <topic>")
		}
		runConsumer(os.Args[2], os.Args[3], os.Args[4])
	case "producer":
		if len(os.Args) != 4 {
			log.Fatal("Использование: go run kafka.go producer <servers> <topic>")
		}
		runProducer(os.Args[2], os.Args[3])
	default:
		log.Fatalf("Неизвестный режим: %s", mode)
	}
}

func runConsumer(bootstrapServers, groupID, topic string) {
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  bootstrapServers,
		"group.id":           groupID,
		"session.timeout.ms": 6000,
		"auto.offset.reset":  "earliest",
	})

	if err != nil {
		log.Fatalf("Не могу создать consumer: %s\n", err)
	}

	fmt.Printf("Consumer запущен, слушаю топик: %s\n", topic)

	err = c.SubscribeTopics([]string{topic}, nil)
	if err != nil {
		log.Fatalf("Не могу подписаться: %s\n", err)
	}

	run := true
	for run {
		select {
		case sig := <-sigchan:
			fmt.Printf("Получен сигнал %v, выключаюсь...\n", sig)
			run = false
		default:
			ev := c.Poll(100)
			if ev == nil {
				continue
			}

			switch e := ev.(type) {
			case *kafka.Message:
				value := Order{}
				err := json.Unmarshal(e.Value, &value)
				if err != nil {
					fmt.Printf("Ошибка парсинга: %s\n", err)
				} else {
					fmt.Printf("📦 Получен заказ: %+v\n", value)
				}
			case kafka.Error:
				fmt.Fprintf(os.Stderr, "Ошибка: %v\n", e)
			}
		}
	}
	c.Close()
}

func runProducer(bootstrapServers, topic string) {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": bootstrapServers,
		"acks":              "all",
	})

	if err != nil {
		log.Fatalf("Не могу создать producer: %v\n", err)
	}
	defer p.Close()

	deliveryChan := make(chan kafka.Event, 10000)

	// Создаем тестовый заказ
	order := Order{
		OrderID:    fmt.Sprintf("order_%d", time.Now().Unix()),
		UserID:     "user_12345",
		TotalPrice: 500.00,
		Items: []Item{
			{ProductID: "535", Quantity: 1, Price: 300},
			{ProductID: "125", Quantity: 2, Price: 100},
		},
	}

	jsonData, err := json.Marshal(order)
	if err != nil {
		log.Fatalf("Ошибка JSON: %v\n", err)
	}

	fmt.Printf("📤 Отправляю в топик %s:\n%s\n", topic, string(jsonData))

	err = p.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          jsonData,
		Key:            []byte(order.OrderID),
	}, deliveryChan)

	if err != nil {
		log.Fatalf("Ошибка отправки: %v\n", err)
	}

	e := <-deliveryChan
	m := e.(*kafka.Message)

	if m.TopicPartition.Error != nil {
		fmt.Printf("❌ Ошибка: %v\n", m.TopicPartition.Error)
	} else {
		fmt.Printf("✅ Отправлено! Топик: %s, партиция: %d, оффсет: %d\n",
			*m.TopicPartition.Topic, m.TopicPartition.Partition, m.TopicPartition.Offset)
	}

	close(deliveryChan)
}
