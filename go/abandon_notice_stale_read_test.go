// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

package glide

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/valkey-io/valkey-glide/go/v2/config"
)

// staleReadNode is a cluster node that only this test listens on. It owns every slot, answers the handshake
// of a client, and keeps the values of its keys. To the first SET it answers TRYAGAIN, as a node does while a
// slot migrates, and does not apply it. It applies every later one.
type staleReadNode struct {
	listener net.Listener
	mu       sync.Mutex
	values   map[string]string
	sets     int
}

func startStaleReadNode(t *testing.T, values map[string]string) *staleReadNode {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("no listener for the fake node: %v", err)
	}
	node := &staleReadNode{listener: listener, values: values}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go node.serve(connection)
		}
	}()
	return node
}

func (node *staleReadNode) port() int {
	return node.listener.Addr().(*net.TCPAddr).Port
}

// setsGot is how many times a SET arrived at the node, applied or not.
func (node *staleReadNode) setsGot() int {
	node.mu.Lock()
	defer node.mu.Unlock()
	return node.sets
}

func (node *staleReadNode) serve(connection net.Conn) {
	defer connection.Close()
	reader := bufio.NewReader(connection)
	for {
		words, err := staleReadNodeCommand(reader)
		if err != nil {
			return
		}
		if len(words) == 0 {
			continue
		}
		if _, err := io.WriteString(connection, node.reply(words)); err != nil {
			return
		}
	}
}

func staleReadNodeBulk(text string) string {
	return fmt.Sprintf("$%d\r\n%s\r\n", len(text), text)
}

func (node *staleReadNode) reply(words []string) string {
	node.mu.Lock()
	defer node.mu.Unlock()
	switch strings.ToUpper(words[0]) {
	case "HELLO":
		return "%3\r\n" +
			staleReadNodeBulk("server") + staleReadNodeBulk("valkey") +
			staleReadNodeBulk("version") + staleReadNodeBulk("7.2.4") +
			staleReadNodeBulk("proto") + ":3\r\n"
	case "PING":
		return "+PONG\r\n"
	case "CLUSTER":
		return fmt.Sprintf("*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n%s:%d\r\n", staleReadNodeBulk("127.0.0.1"), node.port())
	case "INFO":
		return staleReadNodeBulk("# Server\r\nredis_version:7.2.4\r\n")
	case "GET":
		if value, found := node.values[words[1]]; found {
			return staleReadNodeBulk(value)
		}
		return "$-1\r\n"
	case "SET":
		node.sets++
		if node.sets == 1 {
			return "-TRYAGAIN Multiple keys request during rehashing of slot\r\n"
		}
		node.values[words[1]] = words[2]
		return "+OK\r\n"
	default:
		return "+OK\r\n"
	}
}

// staleReadNodeCommand reads the next command of a connection, as its words.
func staleReadNodeCommand(reader *bufio.Reader) ([]string, error) {
	header, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}
	count, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(header, "*")))
	if err != nil {
		return nil, err
	}
	words := make([]string, 0, count)
	for i := 0; i < count; i++ {
		length, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(length, "$")))
		if err != nil {
			return nil, err
		}
		word := make([]byte, size+2)
		if _, err := io.ReadFull(reader, word); err != nil {
			return nil, err
		}
		words = append(words, string(word[:size]))
	}
	return words, nil
}

// A write that its caller gave up must not be applied after what the caller does next.
//
// The node answers TRYAGAIN to the write, so the client waits before it sends the write again. The context of
// the caller ends first, and the caller reads the key. A client that is not told that the caller left sends
// the write again more than a second later: after that read, which returned the value from before the write.
func TestAWriteCutShortByItsContextIsNotSentAfterALaterRead(t *testing.T) {
	node := startStaleReadNode(t, map[string]string{"key": "old"})
	client, err := NewClusterClient(
		config.NewClusterClientConfiguration().
			WithAddress(&config.NodeAddress{Host: "127.0.0.1", Port: node.port()}).
			WithRequestTimeout(5 * time.Second),
	)
	if err != nil {
		t.Fatalf("no client of the fake node: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := client.Set(ctx, "key", "new"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the write was not cut short by its context: %v", err)
	}
	if got := node.setsGot(); got != 1 {
		t.Fatalf("the node got the write %d times before its caller left, not once", got)
	}

	value, err := client.Get(context.Background(), "key")
	if err != nil || value.Value() != "old" {
		t.Fatalf("the read that the caller made next: %q, %v", value.Value(), err)
	}

	// The client sends a request again 1280 ms after a TRYAGAIN.
	time.Sleep(2 * time.Second)
	if got := node.setsGot(); got != 1 {
		t.Errorf("the write that its caller gave up was sent again after a later read: the node got it %d times", got)
	}
	value, err = client.Get(context.Background(), "key")
	if err != nil || value.Value() != "old" {
		t.Errorf("the write was applied after its caller had read: the key holds %q, %v", value.Value(), err)
	}
}
