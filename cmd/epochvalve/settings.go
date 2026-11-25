package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"epochvalve/internal/delivery"
	"github.com/jackc/pgx/v5/pgxpool"
)

type settings struct {
	Primary        string
	Target         string
	Broker         string
	Listen         string
	Member         string
	MaxConnections int32
	Delivery       delivery.Config
}

func readSettings(command string) (settings, error) {
	var s settings
	var err error
	s.Listen = env("EV_LISTEN", "0.0.0.0:8080")
	s.Member = os.Getenv("EV_MEMBER")
	if s.Member == "" {
		host, err := os.Hostname()
		if err != nil {
			return settings{}, fmt.Errorf("read service instance name: %w", err)
		}
		s.Member = host + "-" + strconv.Itoa(os.Getpid())
	}
	count, err := envInteger("EV_MAX_CONNECTIONS", 16, 2, 64)
	if err != nil {
		return settings{}, err
	}
	s.MaxConnections = int32(count)

	if command != "queues" {
		s.Primary, err = postgresURL("PRIMARY")
		if err != nil {
			return settings{}, err
		}
	}
	if command != "publisher" && command != "queues" {
		s.Target, err = postgresURL("TARGET")
		if err != nil {
			return settings{}, err
		}
		if s.Primary == s.Target {
			return settings{}, errors.New("primary and target URLs must identify independent stores")
		}
	}
	if command != "gateway" {
		s.Broker, err = rabbitURL()
		if err != nil {
			return settings{}, err
		}
		partitions, err := envInteger("EV_PARTITIONS", 4, 1, 16)
		if err != nil {
			return settings{}, err
		}
		s.Delivery = delivery.DefaultConfig(env("EV_TOPOLOGY", "epochvalve"), partitions)
		if err := s.Delivery.Validate(); err != nil {
			return settings{}, err
		}
	}
	return s, nil
}

func env(name, otherwise string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return otherwise
}

func envInteger(name string, otherwise, low, high int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return otherwise, nil
	}
	number, err := strconv.Atoi(value)
	if err != nil || number < low || number > high {
		return 0, fmt.Errorf("%s must be an integer in [%d,%d]", name, low, high)
	}
	return number, nil
}

func secretFile(name string) (string, error) {
	file := os.Getenv(name)
	if file == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", name, err)
	}
	secret := strings.TrimRight(string(raw), "\r\n")
	if len(secret) < 16 || len(secret) > 128 || strings.ContainsAny(secret, "\r\n"+string(rune(0))) {
		return "", fmt.Errorf("%s must contain one 16–128 byte secret", name)
	}
	return secret, nil
}

func serverAddress(name string, port int) (string, error) {
	host := os.Getenv(name)
	if host == "" || strings.ContainsAny(host, "/:@?# \t\r\n") {
		return "", fmt.Errorf("%s must contain one service hostname", name)
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func postgresURL(role string) (string, error) {
	host, err := serverAddress("EV_"+role+"_HOST", 5432)
	if err != nil {
		return "", err
	}
	password, err := secretFile("EV_" + role + "_PASSWORD_FILE")
	if err != nil {
		return "", err
	}
	credentials := url.UserPassword(env("EV_DATABASE_USER", "valve"), password)
	uri := url.URL{
		Scheme:   "postgres",
		User:     credentials,
		Host:     host,
		Path:     "/" + env("EV_DATABASE_NAME", "valve"),
		RawQuery: "sslmode=disable",
	}
	return uri.String(), nil
}

func rabbitURL() (string, error) {
	host, err := serverAddress("EV_BROKER_HOST", 5672)
	if err != nil {
		return "", err
	}
	password, err := secretFile("EV_BROKER_PASSWORD_FILE")
	if err != nil {
		return "", err
	}
	uri := url.URL{Scheme: "amqp", User: url.UserPassword(env("EV_BROKER_USER", "valve"), password), Host: host, Path: "/"}
	return uri.String(), nil
}

func openPool(ctx context.Context, role, uri string, connections int32, waitForReady bool) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(uri)
	if err != nil {
		return nil, fmt.Errorf("parse %s database configuration", role)
	}
	config.ConnConfig.ConnectTimeout = 3 * time.Second
	config.ConnConfig.RuntimeParams["application_name"] = "epochvalve-" + role
	config.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "15000"
	config.MaxConns = connections
	config.MaxConnIdleTime = 3 * time.Minute
	config.HealthCheckPeriod = 30 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("open %s pool: %w", role, err)
	}

	if !waitForReady {
		return pool, nil
	}
	ready, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	for {
		err = pool.Ping(ready)
		if err == nil {
			return pool, nil
		}
		timer := time.NewTimer(400 * time.Millisecond)
		select {
		case <-ready.Done():
			timer.Stop()
			pool.Close()
			return nil, fmt.Errorf("%s database did not become ready: %w", role, ready.Err())
		case <-timer.C:
		}
	}
}
