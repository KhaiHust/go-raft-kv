package raft

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/KhaiHust/raft-kv/internal/server"
)

type mockRPCResponse struct {
	term    int
	granted bool
	err     error
}

type mockRPCCall struct {
	peerID   int
	method   string
	args     interface{}
	response chan mockRPCResponse
}

// Each Call waits for a response supplied by the test. Cleanup cancels pending
// calls, including heartbeats and votes from election retries.
type mockServer struct {
	calls chan mockRPCCall
	done  chan struct{}
}

var _ server.IServer = (*mockServer)(nil)

func (s *mockServer) Call(peerID int, method string, args interface{}, reply interface{}) error {
	call := mockRPCCall{peerID, method, args, make(chan mockRPCResponse, 1)}
	select {
	case s.calls <- call:
	case <-s.done:
		return errors.New("mock server stopped")
	}
	select {
	case response := <-call.response:
		if response.err != nil {
			return response.err
		}
		switch reply := reply.(type) {
		case *RequestVoteReply:
			*reply = RequestVoteReply{Term: response.term, VoteGranted: response.granted}
		case *AppendEntriesReply:
			*reply = AppendEntriesReply{Term: response.term, Success: response.granted}
		default:
			return fmt.Errorf("unexpected reply type %T", reply)
		}
		return nil
	case <-s.done:
		return errors.New("mock server stopped")
	}
}

func newRPCModule(t *testing.T, peers ...int) (*ConsensusModule, *mockServer) {
	t.Helper()
	cm := newTestModule(t)
	mock := &mockServer{calls: make(chan mockRPCCall, 100), done: make(chan struct{})}
	cm.peerIds, cm.server = peers, mock
	t.Cleanup(func() { close(mock.done) })
	return cm, mock
}

func nextRPCCall(t *testing.T, mock *mockServer) mockRPCCall {
	t.Helper()
	select {
	case call := <-mock.calls:
		return call
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RPC")
		return mockRPCCall{}
	}
}

func startTestElection(cm *ConsensusModule) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.startElection()
}

func waitForRPCState(t *testing.T, cm *ConsensusModule, state CMSState, term int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		cm.mu.Lock()
		gotState, gotTerm := cm.state, cm.currentTerm
		cm.mu.Unlock()
		if gotState == state && gotTerm == term {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("state/term = %s/%d, want %s/%d", gotState, gotTerm, state, term)
		}
		time.Sleep(time.Millisecond)
	}
}

// Ignored replies have no completion signal. Observe a short window to allow
// asynchronous processing, staying below the minimum 150ms election timeout.
func assertRPCStateStable(t *testing.T, cm *ConsensusModule, state CMSState, term int) {
	t.Helper()
	deadline := time.Now().Add(40 * time.Millisecond)
	for time.Now().Before(deadline) {
		cm.mu.Lock()
		gotState, gotTerm := cm.state, cm.currentTerm
		cm.mu.Unlock()
		if gotState != state || gotTerm != term {
			t.Fatalf("state/term = %s/%d, want %s/%d", gotState, gotTerm, state, term)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestElectionRequestsVotesFromEveryPeer(t *testing.T) {
	cm, mock := newRPCModule(t, 2, 3)
	startTestElection(cm)
	seen := map[int]bool{}
	for i := 0; i < 2; i++ {
		call := nextRPCCall(t, mock)
		args, ok := call.args.(*RequestVoteArgs)
		if call.method != "raft.RequestVote" || !ok || args.Term != 4 || args.CandidateId != cm.id {
			t.Fatalf("unexpected vote request: %+v", call)
		}
		seen[call.peerID] = true
	}
	if !seen[2] || !seen[3] {
		t.Fatalf("requested peers = %v, want 2 and 3", seen)
	}
}

func TestElectionRequiresStrictMajority(t *testing.T) {
	cm, mock := newRPCModule(t, 2, 3, 4)
	startTestElection(cm)
	first, second := nextRPCCall(t, mock), nextRPCCall(t, mock)
	first.response <- mockRPCResponse{term: 4, granted: true}
	assertRPCStateStable(t, cm, Candidate, 4) // Two of four votes is insufficient.
	second.response <- mockRPCResponse{term: 4, granted: true}
	waitForRPCState(t, cm, Leader, 4)
}

func TestElectionIgnoresUnusableReplies(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply mockRPCResponse
	}{
		{"denied", mockRPCResponse{term: 4}},
		{"older term", mockRPCResponse{term: 3, granted: true}},
		{"RPC error", mockRPCResponse{err: errors.New("unreachable")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm, mock := newRPCModule(t, 2)
			startTestElection(cm)
			call := nextRPCCall(t, mock)
			call.response <- tc.reply
			assertRPCStateStable(t, cm, Candidate, 4)
		})
	}
}

func TestHigherTermVoteReplyStepsDownAfterLeadership(t *testing.T) {
	cm, mock := newRPCModule(t, 2, 3)
	startTestElection(cm)
	first, second := nextRPCCall(t, mock), nextRPCCall(t, mock)
	first.response <- mockRPCResponse{term: 4, granted: true}
	waitForRPCState(t, cm, Leader, 4)
	second.response <- mockRPCResponse{term: 8}
	waitForRPCState(t, cm, Follower, 8)
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.votedFor != -1 {
		t.Errorf("votedFor = %d, want -1", cm.votedFor)
	}
}

func TestDelayedVoteCannotElectNewerTerm(t *testing.T) {
	cm, mock := newRPCModule(t, 2)
	startTestElection(cm)
	oldCall := nextRPCCall(t, mock)
	startTestElection(cm)
	newCall := nextRPCCall(t, mock)
	oldCall.response <- mockRPCResponse{term: 4, granted: true}
	assertRPCStateStable(t, cm, Candidate, 5)
	newCall.response <- mockRPCResponse{term: 5, granted: true}
	waitForRPCState(t, cm, Leader, 5)
}

func TestDelayedVoteCannotLowerCurrentTerm(t *testing.T) {
	cm, mock := newRPCModule(t, 2)
	startTestElection(cm)
	call := nextRPCCall(t, mock)
	cm.mu.Lock()
	cm.becomeFollower(8)
	cm.mu.Unlock()
	call.response <- mockRPCResponse{term: 6}
	assertRPCStateStable(t, cm, Follower, 8)
}

func TestElectionRetriesWithoutReplies(t *testing.T) {
	cm, mock := newRPCModule(t, 2)
	startTestElection(cm)
	for _, wantTerm := range []int{4, 5} {
		call := nextRPCCall(t, mock)
		args, ok := call.args.(*RequestVoteArgs)
		if call.method != "raft.RequestVote" || !ok || args.Term != wantTerm {
			t.Fatalf("unexpected election RPC: %+v, want term %d", call, wantTerm)
		}
	}
}

func TestLeaderSendsRepeatedHeartbeatsToEveryPeer(t *testing.T) {
	cm, mock := newRPCModule(t, 2, 3)
	cm.mu.Lock()
	cm.startLeader()
	cm.mu.Unlock()
	// Keep replies blocked and observe two full heartbeat rounds.
	counts := map[int]int{}
	for i := 0; i < 4; i++ {
		call := nextRPCCall(t, mock)
		args, ok := call.args.(*AppendEntriesArgs)
		if call.method != "raft.AppendEntries" || !ok || args.Term != 3 || args.LeaderId != cm.id || len(args.Entries) != 0 {
			t.Fatalf("unexpected heartbeat: %+v", call)
		}
		counts[call.peerID]++
	}
	if counts[2] != 2 || counts[3] != 2 {
		t.Fatalf("heartbeat counts = %v, want two per peer", counts)
	}
}

func TestHeartbeatReplyTerms(t *testing.T) {
	for _, tc := range []struct {
		name        string
		reply       mockRPCResponse
		currentTerm int
		wantState   CMSState
		wantTerm    int
	}{
		{"higher term", mockRPCResponse{term: 8}, 3, Follower, 8},
		{"same term", mockRPCResponse{term: 3, granted: true}, 3, Leader, 3},
		{"older term", mockRPCResponse{term: 2}, 3, Leader, 3},
		{"delayed reply", mockRPCResponse{term: 6}, 8, Leader, 8},
		{"RPC error", mockRPCResponse{err: errors.New("unreachable")}, 3, Leader, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm, mock := newRPCModule(t, 2)
			cm.mu.Lock()
			cm.state = Leader
			cm.mu.Unlock()
			cm.sendHeartbeatsFromLeader()
			call := nextRPCCall(t, mock)
			cm.mu.Lock()
			cm.currentTerm = tc.currentTerm
			cm.mu.Unlock()
			call.response <- tc.reply
			if tc.wantState == Follower {
				waitForRPCState(t, cm, tc.wantState, tc.wantTerm)
			} else {
				assertRPCStateStable(t, cm, tc.wantState, tc.wantTerm)
			}
		})
	}
}

func TestHeartbeatLoopStopsWhenLeaderTermChanges(t *testing.T) {
	cm, mock := newRPCModule(t, 2)
	cm.mu.Lock()
	cm.startLeader()
	cm.mu.Unlock()
	nextRPCCall(t, mock) // First heartbeat from term 3.
	cm.mu.Lock()
	// Simulate leadership in a newer term, without starting a replacement loop.
	cm.currentTerm = 4
	cm.mu.Unlock()
	select {
	case call := <-mock.calls:
		t.Fatalf("obsolete leader loop sent another heartbeat: %+v", call)
	case <-time.After(120 * time.Millisecond):
	}
}

func TestFollowerDoesNotSendHeartbeats(t *testing.T) {
	cm, mock := newRPCModule(t, 2)
	cm.sendHeartbeatsFromLeader()
	select {
	case call := <-mock.calls:
		t.Fatalf("follower sent RPC: %+v", call)
	case <-time.After(40 * time.Millisecond):
	}
}
