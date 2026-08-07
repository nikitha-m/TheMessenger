package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

type Message struct {
	Src  string         `json:"src"`
	Dest string         `json:"dest"`
	Body map[string]any `json:"body"`
}

type Node struct {
	nodeID    string
	nodeIDs   []string
	nextMsgId int
	mu        sync.Mutex
	pending   map[int]chan map[string]any
}

func (n *Node) Send(dest string, body map[string]any) {
	n.mu.Lock()
	body["msg_id"] = n.nextMsgId
	n.nextMsgId++
	n.mu.Unlock()

	msg := Message{
		Src:  n.nodeID,
		Dest: dest,
		Body: body,
	}

	data, err := json.Marshal(msg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal error: %v\n", err)
		return
	}
	fmt.Fprintf(os.Stdout, "%s\n", data)
}

func (n *Node) Reply(request Message, body map[string]any) {
	body["in_reply_to"] = request.Body["msg_id"].(float64)
	n.Send(request.Src, body)
}
func (n *Node) sync_rpc(dest string, inner map[string]any, timeout time.Duration) (map[string]any, error) {
	for range 3 {
		n.mu.Lock()
		msgID := n.nextMsgId
		n.nextMsgId++
		ch := make(chan map[string]any, 1)
		n.pending[msgID] = ch
		n.mu.Unlock()

		n.Send(dest, inner)

		select {
		case reply, ok := <-ch:
			if !ok {
				return nil, fmt.Errorf("sync_rpc chan closed")
			}
			n.mu.Lock()
			delete(n.pending, msgID)
			n.mu.Unlock()
			return reply, nil
		case <-time.After(timeout):
			n.mu.Lock()
			delete(n.pending, msgID)
			n.mu.Unlock()

		}
	}
	return nil, fmt.Errorf("rpc timeout")
}

func (n *Node) inbox(msg Message) {
	body := msg.Body
	inReplyTo, ok := body["in_reply_to"].(int)
	if !ok {
		return
	}

	n.mu.Lock()
	ch, exists := n.pending[inReplyTo]
	n.mu.Unlock()

	if exists {
		ch <- msg.Body
	}
}

func (n *Node) HandleMsg(msg Message) {
	body := msg.Body
	msgType := body["type"].(string)
	val := map[string]any{}

	if msgType == "init" {
		val["type"] = "init_ok"
		n.Reply(msg, val)
	} else if msgType == "echo" {
		val["type"] = "echo_ok"
		val["echo"] = body["echo"]
		n.Reply(msg, val)
	} else if msgType == "proxy" {
		target := body["target"].(string)
		inner := body["inner"].(map[string]any)
		n.sync_rpc(target, inner, 1*time.Second)
	} else {
		n.inbox(msg)
	}
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)

	node := &Node{
		pending: make(map[int]chan map[string]any),
	}

	for scanner.Scan() {
		line := scanner.Bytes()

		var msg Message

		err := json.Unmarshal(line, &msg)

		if err != nil {
			fmt.Fprintf(os.Stderr, "Error while parsing JSON: %v\n", err)
			continue
		}
		node.nodeID = msg.Dest
		go node.HandleMsg(msg)
	}
}
