package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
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
}

func (n *Node) Send(request Message, body map[string]any) {
	body["msg_id"] = n.nextMsgId
	n.nextMsgId++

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

func main() {
	scanner := bufio.NewScanner(os.Stdin)

	// Need to maintain state, so I've put it outside the loop
	var node Node

	for scanner.Scan() {
		line := scanner.Bytes()

		var msg Message

		err := json.Unmarshal(line, &msg)

		if err != nil {
			fmt.Println("Error while parsing JSON", err)
		}
		body := msg.Body
		msgType := body["type"].(string)

		fmt.Println(msg.Src, msg.Dest, msgType)

		if msgType == "init" {
			val := map[string]any{
				"type": "init_ok",
			}
			node.Reply(msg, val)
		}
	}

}
