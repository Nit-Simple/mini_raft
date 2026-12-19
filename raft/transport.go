package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"time"
)

type HTTPTransport struct {
	peerAddrs map[int]string
	client    *http.Client
}

func NewHTTPTransport(peerAddrs map[int]string, timeout time.Duration) *HTTPTransport {
	addrs := make(map[int]string, len(peerAddrs))
	for id, addr := range peerAddrs {
		addrs[id] = strings.TrimRight(addr, "/")
	}
	if timeout <= 0 {
		timeout = 100 * time.Millisecond
	}
	return &HTTPTransport{
		peerAddrs: addrs,
		client:    &http.Client{Timeout: timeout},
	}
}

func (t *HTTPTransport) SendRequestVote(peerID int, args RequestVoteArgs) (RequestVoteReply, bool) {
	var reply RequestVoteReply
	ok := t.postJSON(peerID, "/raft/request-vote", args, &reply)
	return reply, ok
}

func (t *HTTPTransport) SendAppendEntries(peerID int, args AppendEntriesArgs) (AppendEntriesReply, bool) {
	var reply AppendEntriesReply
	ok := t.postJSON(peerID, "/raft/append-entries", args, &reply)
	return reply, ok
}

func (t *HTTPTransport) postJSON(peerID int, path string, reqBody, respBody any) bool {
	base, ok := t.peerAddrs[peerID]
	if !ok {
		return false
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return false
	}

	resp, err := t.client.Post(base+path, "application/json", bytes.NewReader(payload))
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return false
	}
	return json.NewDecoder(resp.Body).Decode(respBody) == nil
}

func NewHTTPHandler(node *Node) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /raft/request-vote", func(w http.ResponseWriter, r *http.Request) {
		var args RequestVoteArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		reply := node.HandleRequestVote(args)
		writeJSON(w, reply)
	})

	mux.HandleFunc("POST /raft/append-entries", func(w http.ResponseWriter, r *http.Request) {
		var args AppendEntriesArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		reply := node.HandleAppendEntries(args)
		writeJSON(w, reply)
	})

	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

type HTTPServer struct {
	ln     net.Listener
	server *http.Server
}

func NewHTTPServer(addr string, node *Node) (*HTTPServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	return NewHTTPServerWithListener(ln, node), nil
}

func NewHTTPServerWithListener(ln net.Listener, node *Node) *HTTPServer {
	return &HTTPServer{
		ln: ln,
		server: &http.Server{
			Handler: NewHTTPHandler(node),
		},
	}
}

func (s *HTTPServer) Addr() string {
	return "http://" + s.ln.Addr().String()
}

func (s *HTTPServer) Start() {
	go func() {
		_ = s.server.Serve(s.ln)
	}()
}

func (s *HTTPServer) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_ = s.server.Shutdown(ctx)
}
