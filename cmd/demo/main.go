// demo sends one payment and shows it at every stop on the way to PostgreSQL.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/JashRashne/PayStorm/internal/httpapi"
	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "FAILED:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	start := time.Now()
	tx := payment.Transaction{
		RunID: "demo", TransactionID: newID(start),
		AccountID: "acc_42", MerchantID: "mer_7", Currency: "INR",
		AmountMinor: 7_500_000, // 75,000 rupees, over the review limit
		EventTime:   start.UTC().Truncate(time.Microsecond), RuleVersion: 1,
	}

	body, _ := json.Marshal(tx)
	fmt.Printf("1. Send a payment to the API\n   %s\n\n", body)
	receipt, reply, err := send(ctx, body)
	if err != nil {
		return err
	}
	fmt.Printf("2. The API replies 202, so Kafka already has it\n   %s\n\n", reply)

	rec, err := find(ctx, tx.TransactionID, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		kafka.TransactionsTopic: {receipt.Partition: kgo.NewOffset().At(receipt.Offset)},
	}))
	if err != nil {
		return fmt.Errorf("transaction in Kafka: %w", err)
	}
	if rec.Offset != receipt.Offset {
		return fmt.Errorf("found at offset %d, but the receipt says %d", rec.Offset, receipt.Offset)
	}
	fmt.Printf("3. Read it from Kafka at the receipt's position (partition %d, offset %d)\n   %s\n\n", rec.Partition, rec.Offset, rec.Value)

	rec, err = find(ctx, tx.TransactionID, kgo.ConsumeTopics(kafka.DecisionsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(start.Add(-time.Second).UnixMilli())))
	if err != nil {
		return fmt.Errorf("decision in Kafka: %w", err)
	}
	fmt.Printf("4. The screener published a decision\n   %s\n\n", rec.Value)

	decision, amount, took, err := saved(ctx, tx)
	if err != nil {
		return fmt.Errorf("row in PostgreSQL: %w", err)
	}
	if decision != string(payment.Review) || amount != tx.AmountMinor {
		return fmt.Errorf("saved as %s with amount %d", decision, amount)
	}
	fmt.Printf("5. The writer saved it to PostgreSQL\n   decision=%s amount_minor=%d, %d ms after the API received it\n\n",
		decision, amount, took.Milliseconds())

	answer, err := lookup(ctx, tx, receipt)
	if err != nil {
		return fmt.Errorf("lookup: %w", err)
	}
	fmt.Printf("6. Ask the API about it with GET /transactions/{id}\n   %s\n\nPASSED: one payment went all the way through.\n", answer)
	return nil
}

func send(ctx context.Context, body []byte) (httpapi.Receipt, []byte, error) {
	var parsed struct {
		Receipt httpapi.Receipt `json:"receipt"`
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, service.Env("API_URL", "http://localhost:8080")+"/transactions", bytes.NewReader(body))
	if err != nil {
		return parsed.Receipt, nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return parsed.Receipt, nil, err
	}
	defer resp.Body.Close()
	reply, err := io.ReadAll(resp.Body)
	if err != nil {
		return parsed.Receipt, nil, err
	}
	reply = bytes.TrimSpace(reply)
	if resp.StatusCode != http.StatusAccepted {
		return parsed.Receipt, nil, fmt.Errorf("API replied %d: %s", resp.StatusCode, reply)
	}
	err = json.Unmarshal(reply, &parsed)
	return parsed.Receipt, reply, err
}

func lookup(ctx context.Context, tx payment.Transaction, receipt httpapi.Receipt) ([]byte, error) {
	url := fmt.Sprintf("%s/transactions/%s?run_id=%s&partition=%d&offset=%d",
		service.Env("API_URL", "http://localhost:8080"), tx.TransactionID, tx.RunID, receipt.Partition, receipt.Offset)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var answer httpapi.LookupReply
	if err := json.Unmarshal(body, &answer); err != nil || answer.Status != httpapi.StatusSaved {
		return nil, fmt.Errorf("API replied %d: %s", resp.StatusCode, body)
	}
	return bytes.TrimSpace(body), nil
}

// find reads records without joining a consumer group, so it never disturbs
// the screener's or writer's position.
func find(ctx context.Context, id string, opts ...kgo.Opt) (*kgo.Record, error) {
	client, err := kgo.NewClient(append(opts, kgo.SeedBrokers(service.Brokers()...))...)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	for {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return nil, err
		}
		for _, rec := range fetches.Records() {
			var tx payment.Transaction
			if json.Unmarshal(rec.Value, &tx) == nil && tx.TransactionID == id {
				return rec, nil
			}
		}
	}
}

func saved(ctx context.Context, tx payment.Transaction) (decision string, amount int64, took time.Duration, err error) {
	conn, err := pgx.Connect(ctx, service.DatabaseURL())
	if err != nil {
		return "", 0, 0, err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	for {
		var acceptedAt, savedAt time.Time
		err = conn.QueryRow(ctx, `SELECT decision, amount_minor, accepted_at, saved_at
			FROM transactions WHERE run_id = $1 AND transaction_id = $2`, tx.RunID, tx.TransactionID).
			Scan(&decision, &amount, &acceptedAt, &savedAt)
		if !errors.Is(err, pgx.ErrNoRows) {
			return decision, amount, savedAt.Sub(acceptedAt), err
		}
		select {
		case <-ctx.Done():
			return "", 0, 0, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// newID makes a UUIDv7. It starts with the time, so new IDs land next to each
// other in the database index, which is much faster than random IDs.
func newID(now time.Time) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	ms := now.UnixMilli()
	for i := range 6 {
		b[i] = byte(ms >> (40 - 8*i))
	}
	b[6] = b[6]&0x0f | 0x70
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
