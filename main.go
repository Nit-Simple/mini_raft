package main

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"raft/raft"
)

func main() {
	const numNodes = 3

	dataDir, err := os.MkdirTemp("", "mini-raft-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dataDir)

	peers := make([]int, numNodes)
	addrs := make(map[int]string, numNodes)
	listeners := make(map[int]net.Listener, numNodes)

	for i := range numNodes {
		peers[i] = i
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic(err)
		}
		listeners[i] = ln
		addrs[i] = "http://" + ln.Addr().String()
	}

	nodes := make(map[int]*raft.Node, numNodes)
	servers := make(map[int]*raft.HTTPServer, numNodes)
	applyChs := make(map[int]chan raft.ApplyMsg, numNodes)

	for _, id := range peers {
		ch := make(chan raft.ApplyMsg, 16)
		applyChs[id] = ch

		cfg := raft.DefaultConfig()
		cfg.ApplyCh = ch
		cfg.Persister = raft.NewFilePersister(filepath.Join(dataDir, fmt.Sprintf("node-%d.json", id)))

		tr := raft.NewHTTPTransport(addrs, 100*time.Millisecond)
		node := raft.NewNode(id, peers, tr, cfg)
		srv := raft.NewHTTPServerWithListener(listeners[id], node)

		nodes[id] = node
		servers[id] = srv
		srv.Start()
		node.Start()
	}

	defer func() {
		for _, node := range nodes {
			node.Stop()
		}
		for _, srv := range servers {
			srv.Close()
		}
	}()

	leaderID, term := waitForLeader(nodes, 3*time.Second)
	fmt.Printf("elected leader: node %d (term %d)\n", leaderID, term)

	commands := []string{"set a=1", "set b=2", "set a=3"}
	for _, cmd := range commands {
		idx, cmdTerm, ok := nodes[leaderID].Propose(cmd)
		if !ok {
			panic("leader rejected proposal")
		}
		fmt.Printf("proposed index=%d term=%d cmd=%q\n", idx, cmdTerm, cmd)
	}

	for _, id := range peers {
		for range commands {
			select {
			case msg := <-applyChs[id]:
				fmt.Printf("node %d applied index=%d term=%d cmd=%q\n", id, msg.Index, msg.Term, msg.Command)
			case <-time.After(3 * time.Second):
				panic(fmt.Sprintf("node %d timed out waiting for apply", id))
			}
		}
	}
}

func waitForLeader(nodes map[int]*raft.Node, timeout time.Duration) (int, int) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, node := range nodes {
			term, role, _ := node.State()
			if role == raft.Leader {
				return id, term
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	panic("timed out waiting for leader")
}
