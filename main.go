package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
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
}

func (n *Node) Send(request Message, body map[string]any) {
	n.mu.Lock()
	body["msg_id"] = n.nextMsgId
	n.nextMsgId++
	n.mu.Unlock()

	msg := Message{
		Src:  request.Dest,
		Dest: request.Src,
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
	n.Send(request, body)
}

func (n *Node) HandleMsg(msg Message) {

	body := msg.Body
	fmt.Println(msg.Src, msg.Dest, body["type"])
	msgType := body["type"].(string)
	val := map[string]any{}

	if msgType == "init" {
		val["type"] = "init_ok"
	} else if msgType == "echo" {
		val["type"] = "echo_ok"
		val["echo"] = body["echo"]
	}
	n.Reply(msg, val)
}

func main() {
	scanner := bufio.NewScanner(os.Stdin)

	var node Node

	for scanner.Scan() {
		line := scanner.Bytes()

		var msg Message

		err := json.Unmarshal(line, &msg)

		if err != nil {
			fmt.Println("Error while parsing JSON", err)
			continue
		}
		go node.HandleMsg(msg)
	}

}
