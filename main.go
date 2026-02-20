package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"

	_ "github.com/lib/pq"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/sqs"
)

func main() {

	connStr := "host=localhost port=5432 user=user password=password dbname=interview sslmode=disable"
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		log.Fatal("DB connection error:", err)
	}
	defer db.Close()

	fmt.Println("Connected to Postgres")

	sess := session.Must(session.NewSession(&aws.Config{
		Region:   aws.String("ap-south-1"),
		Endpoint: aws.String("http://localhost:4566"),
	}))

	svc := sqs.New(sess)

	queueURL := "http://localhost:4566/000000000000/test-queue"

	result, err := svc.ReceiveMessage(&sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(queueURL),
		MaxNumberOfMessages: aws.Int64(1),
	})

	if err != nil {
		log.Fatal("Receive error:", err)
	}

	if len(result.Messages) == 0 {
		fmt.Println("No messages found")
		return
	}

	msg := result.Messages[0]
	fmt.Println("Message received:", *msg.Body)

	// Parse raw JSON
	var raw map[string]interface{}
	err = json.Unmarshal([]byte(*msg.Body), &raw)
	if err != nil {
		fmt.Println("Invalid JSON, skipping")
		return
	}

	email, _ := raw["mail"].(string)
	name, _ := raw["name"].(string)
	surname, _ := raw["surname"].(string)

	var sourceType string
	var normalized map[string]interface{}

	// ---- ROUTE TYPE ----
	if route, ok := raw["route"]; ok {

		sourceType = "route"
		routes := route.([]interface{})

		first := routes[0].(map[string]interface{})
		last := routes[len(routes)-1].(map[string]interface{})

		start := first["from"]
		end := last["to"]

		totalDuration := 0
		for _, r := range routes {
			m := r.(map[string]interface{})
			totalDuration += int(m["duration"].(float64))
		}

		normalized = map[string]interface{}{
			"start":          start,
			"end":            end,
			"total_duration": totalDuration,
		}

		// ---- LOCATIONS TYPE ----
	} else if locations, ok := raw["locations"]; ok {

		sourceType = "locations"
		locs := locations.([]interface{})

		path := []string{}
		var firstTs int64
		var lastTs int64

		for i, l := range locs {
			m := l.(map[string]interface{})
			path = append(path, m["location"].(string))

			ts := int64(m["timestamp"].(float64))
			if i == 0 {
				firstTs = ts
			}
			lastTs = ts
		}

		normalized = map[string]interface{}{
			"path":            path,
			"first_timestamp": firstTs,
			"last_timestamp":  lastTs,
		}

	} else {
		fmt.Println("Unknown structure, skipping")
		return
	}

	normalizedJSON, _ := json.Marshal(normalized)

	_, err = db.Exec(`
	INSERT INTO messages
	(message_id, email, name, surname, source_type, normalized_payload)
	VALUES ($1, $2, $3, $4, $5, $6)
	`,
		*msg.MessageId,
		email,
		name,
		surname,
		sourceType,
		string(normalizedJSON),
	)

	if err != nil {
		log.Fatal("Insert error:", err)
	}

	fmt.Println("Message normalized and inserted")

	_, err = svc.DeleteMessage(&sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: msg.ReceiptHandle,
	})

	if err != nil {
		log.Fatal("Delete error:", err)
	}

	fmt.Println("Message deleted from queue")
}