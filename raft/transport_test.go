package raft

import (
	"net"
	"testing"
	"time"
)

type httpCluster struct {
	nodes   map[int]*Node
	servers map[int]*HTTPServer
	rec     *applyRecorder
}

func newHTTPCluster(t *testing.T, n int) *httpCluster {
	t.Helper()

	peers := make([]int, n)
	addrs := make(map[int]string, n)
	listeners := make(map[int]net.Listener, n)

	for i := range n {
		peers[i] = i
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen failed: %v", err)
		}
		listeners[i] = ln
		addrs[i] = "http://" + ln.Addr().String()
	}

	nodes := make(map[int]*Node, n)
	servers := make(map[int]*HTTPServer, n)
	rec := &applyRecorder{
		msgs: make(map[int][]ApplyMsg, n),
		stop: make(chan struct{}),
	}

	for _, id := range peers {
		ch := make(chan ApplyMsg, 64)
		cfg := DefaultConfig()
		cfg.ApplyCh = ch
		tr := NewHTTPTransport(addrs, 80*time.Millisecond)
		node := NewNode(id, peers, tr, cfg)
		nodes[id] = node

		srv := NewHTTPServerWithListener(listeners[id], node)
		servers[id] = srv

		rec.wg.Add(1)
		go func(nodeID int, applyCh chan ApplyMsg) {
			defer rec.wg.Done()
			for {
				select {
				case <-rec.stop:
					return
				case msg := <-applyCh:
					rec.mu.Lock()
					rec.msgs[nodeID] = append(rec.msgs[nodeID], msg)
					rec.mu.Unlock()
				}
			}
		}(id, ch)
	}

	return &httpCluster{nodes: nodes, servers: servers, rec: rec}
}

func (c *httpCluster) startAll() {
	for _, srv := range c.servers {
		srv.Start()
	}
	for _, node := range c.nodes {
		node.Start()
	}
}

func (c *httpCluster) stopAll() {
	for _, node := range c.nodes {
		node.Stop()
	}
	for _, srv := range c.servers {
		srv.Close()
	}
	c.rec.stopAll()
}

func (c *httpCluster) waitForLeader(t *testing.T, timeout time.Duration, skip int) (int, int) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, node := range c.nodes {
			if id == skip {
				continue
			}
			term, role, _ := node.State()
			if role == Leader {
				return id, term
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for HTTP cluster leader")
	return -1, -1
}

func TestHTTPClusterElectionAndReplication(t *testing.T) {
	c := newHTTPCluster(t, 3)
	c.startAll()
	defer c.stopAll()

	leader, _ := c.waitForLeader(t, 3*time.Second, -1)

	cmds := []any{"put k1=v1", "put k2=v2", "del k1"}
	for _, cmd := range cmds {
		if _, _, ok := c.nodes[leader].Propose(cmd); !ok {
			t.Fatalf("leader %d rejected propose %v", leader, cmd)
		}
	}

	for id := range c.nodes {
		c.rec.waitForCommands(t, id, cmds, 3*time.Second)
	}
}

func TestHTTPClusterLeaderFailover(t *testing.T) {
	c := newHTTPCluster(t, 3)
	c.startAll()
	defer c.stopAll()

	oldLeader, oldTerm := c.waitForLeader(t, 3*time.Second, -1)
	if _, _, ok := c.nodes[oldLeader].Propose("before-crash"); !ok {
		t.Fatalf("failed to propose before crash")
	}
	for id := range c.nodes {
		c.rec.waitForCommands(t, id, []any{"before-crash"}, 3*time.Second)
	}

	c.nodes[oldLeader].Stop()
	c.servers[oldLeader].Close()

	newLeader, newTerm := c.waitForLeader(t, 3*time.Second, oldLeader)
	if newTerm <= oldTerm {
		t.Fatalf("expected term > %d, got %d", oldTerm, newTerm)
	}
	if _, _, ok := c.nodes[newLeader].Propose("after-crash"); !ok {
		t.Fatalf("failed to propose after failover")
	}

	for id := range c.nodes {
		if id == oldLeader {
			continue
		}
		c.rec.waitForCommands(t, id, []any{"before-crash", "after-crash"}, 3*time.Second)
	}
}
