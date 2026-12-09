package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"epochvalve/internal/gateway"
	"epochvalve/internal/identity"
)

type sender struct {
	client  *gateway.Client
	retries int
	out     *json.Encoder
}

func runIngest(ctx context.Context, args []string, input io.Reader, output io.Writer) error {
	flags := flag.NewFlagSet("ingest", flag.ContinueOnError)
	origin := flags.String("gateway", env("EV_GATEWAY", "http://gateway:8080"), "gateway HTTP origin")
	batch := flags.Int("batch", 12, "frames per atomic submission")
	retries := flags.Int("retries", 3, "maximum transient retries per batch")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *batch < 1 || *batch > identity.MaxBatch || *retries < 0 || *retries > 10 {
		return errors.New("invalid ingest arguments")
	}
	client, err := gateway.NewClient(*origin)
	if err != nil {
		return err
	}
	stream := sender{client: client, retries: *retries, out: json.NewEncoder(output)}
	return stream.consume(ctx, input, *batch)
}

func (s sender) consume(ctx context.Context, input io.Reader, batchSize int) error {
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 4096), 16<<10)
	var line, lineStart int
	batch := make([]identity.Frame, 0, batchSize)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line++
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		frame, err := gateway.ReadFrame(raw)
		if err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
		if len(batch) == 0 {
			lineStart = line
		}
		batch = append(batch, frame)
		if len(batch) == batchSize {
			if err := s.send(ctx, batch); err != nil {
				return fmt.Errorf("lines %d–%d: %w", lineStart, line, err)
			}
			batch = batch[:0]
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read near line %d: %w", line+1, err)
	}
	if len(batch) > 0 {
		if err := s.send(ctx, batch); err != nil {
			return fmt.Errorf("lines %d–%d: %w", lineStart, line, err)
		}
	}
	return nil
}

func (s sender) send(ctx context.Context, frames []identity.Frame) error {
	for attempt := 0; ; attempt++ {
		result, held, isHeld, err := s.client.Submit(ctx, frames)
		if err == nil {
			if isHeld {
				for _, entry := range held.Events {
					if err := s.out.Encode(entry); err != nil {
						return fmt.Errorf("print held frame %d: %w", entry.BatchID, err)
					}
				}
				return nil
			}
			for _, receipt := range result.Events {
				if err := s.out.Encode(receipt); err != nil {
					return fmt.Errorf("print accepted event %d: %w", receipt.Commit, err)
				}
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt >= s.retries || !gateway.Retryable(err) {
			return err
		}
		timer := time.NewTimer((time.Duration(1) << min(attempt, 5)) * 100 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func runStatus(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("status", flag.ContinueOnError)
	origin := flags.String("gateway", env("EV_GATEWAY", "http://gateway:8080"), "gateway HTTP origin")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("status takes only the optional gateway origin")
	}
	client, err := gateway.NewClient(*origin)
	if err != nil {
		return err
	}
	status, err := client.Status(ctx)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(status)
}
