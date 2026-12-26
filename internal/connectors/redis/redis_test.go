package redis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"

	"rl-probe/internal/domain"
)

func startMockRedis(t *testing.T, authFail bool) (string, int, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go handleMockConn(conn, authFail)
		}
	}()
	addr := ln.Addr().(*net.TCPAddr)
	return "127.0.0.1", addr.Port, func() {
		_ = ln.Close()
		<-done
	}
}

func handleMockConn(conn net.Conn, authFail bool) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		args, err := readRESPArray(r)
		if err != nil || len(args) == 0 {
			return
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "AUTH":
			if authFail {
				_, _ = io.WriteString(conn, "-WRONGPASS invalid password\r\n")
			} else {
				_, _ = io.WriteString(conn, "+OK\r\n")
			}
		case "PING":
			_, _ = io.WriteString(conn, "+PONG\r\n")
		case "SELECT":
			_, _ = io.WriteString(conn, "+OK\r\n")
		case "INFO":
			if len(args) > 1 && strings.ToLower(args[1]) == "server" {
				body := "# Server\r\nredis_version:7.4.1\r\n"
				_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(body), body)
			} else {
				body := "# Keyspace\r\ndb0:keys=3,expires=0,avg_ttl=0\r\n"
				_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(body), body)
			}
		case "SCAN":
			_, _ = io.WriteString(conn, "*2\r\n$1\r\n0\r\n*3\r\n$16\r\nsession:user:101\r\n$16\r\nsession:user:102\r\n$8\r\ncart:101\r\n")
		case "TYPE":
			if len(args) > 1 && strings.HasPrefix(args[1], "cart:") {
				_, _ = io.WriteString(conn, "+hash\r\n")
			} else {
				_, _ = io.WriteString(conn, "+string\r\n")
			}
		default:
			_, _ = io.WriteString(conn, "-ERR unknown command\r\n")
		}
	}
}

func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array")
	}
	n, _ := strconv.Atoi(line[1:])
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, _ := strconv.Atoi(strings.TrimSpace(lenLine)[1:])
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func TestRedisConnector_DiscoveryAndScope(t *testing.T) {
	host, port, stop := startMockRedis(t, false)
	defer stop()

	c := NewConnector(Config{Host: host, Port: port})
	ctx := context.Background()

	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	meta, err := c.DiscoverMetadata(ctx)
	if err != nil || meta.Name != "redis" || meta.Version != "7.4.1" {
		t.Fatalf("unexpected metadata: %+v (err=%v)", meta, err)
	}

	allStructs, err := c.DiscoverStructures(ctx, nil)
	if err != nil || len(allStructs) != 2 {
		t.Fatalf("expected 2 prefixes (cart, session), got %+v (err=%v)", allStructs, err)
	}

	scope := map[string]any{"tables": []string{"cart"}}
	fields, err := c.DiscoverFields(ctx, scope)
	if err != nil || len(fields) != 1 || fields[0].Type != "hash" {
		t.Fatalf("unexpected fields: %+v (err=%v)", fields, err)
	}

	stats, err := c.DiscoverStatistics(ctx, nil)
	if err != nil || len(stats) != 2 || stats[1].RowCount != 2 {
		t.Fatalf("unexpected stats: %+v (err=%v)", stats, err)
	}
}

func TestRedisConnector_AuthError(t *testing.T) {
	host, port, stop := startMockRedis(t, true)
	defer stop()

	c := NewConnector(Config{Host: host, Port: port, Password: "wrong"})
	err := c.Ping(context.Background())
	var pErr *domain.ProbeError
	if !errors.As(err, &pErr) || pErr.Code != domain.ErrCredentialError {
		t.Fatalf("expected ErrCredentialError, got %v", err)
	}
}
