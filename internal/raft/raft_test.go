package raft

import (
	"testing"
	"time"
)

// No peers are configured because server.Server.Call is an unimplemented stub.
// These tests exercise local state transitions without changing production code.
func newTestModule(t *testing.T) *ConsensusModule {
	t.Helper()
	cm := &ConsensusModule{
		id: 1, currentTerm: 3, votedFor: -1, state: Follower,
		electionResetEvent: time.Now(),
	}
	t.Cleanup(func() {
		cm.mu.Lock()
		defer cm.mu.Unlock()
		cm.state = CMSState("Stopped")
	})
	return cm
}

func TestElectionTimeoutRange(t *testing.T) {
	cm := newTestModule(t)
	for i := 0; i < 1000; i++ {
		timeout := cm.electionTimeout()
		if timeout < 150*time.Millisecond || timeout >= 300*time.Millisecond {
			t.Fatalf("election timeout %v outside [150ms, 300ms)", timeout)
		}
	}
}

func TestStartElectionElectsSingleNodeLeader(t *testing.T) {
	for _, state := range []CMSState{Follower, Candidate} {
		t.Run(string(state), func(t *testing.T) {
			cm := newTestModule(t)
			cm.state = state
			cm.votedFor = 2
			cm.electionResetEvent = time.Now().Add(-time.Second)
			before := time.Now()
			cm.mu.Lock()
			defer cm.mu.Unlock()
			cm.startElection()
			if cm.state != Leader {
				t.Errorf("state = %s, want Leader", cm.state)
			}
			if cm.currentTerm != 4 {
				t.Errorf("term = %d, want 4", cm.currentTerm)
			}
			if cm.votedFor != cm.id {
				t.Errorf("votedFor = %d, want self (%d)", cm.votedFor, cm.id)
			}
			if cm.electionResetEvent.Before(before) || cm.electionResetEvent.After(time.Now()) {
				t.Errorf("election reset time = %v, want current time", cm.electionResetEvent)
			}
		})
	}
}

func TestSingleNodeReelectionsAdvanceTerm(t *testing.T) {
	cm := newTestModule(t)
	cm.mu.Lock()
	defer cm.mu.Unlock()
	for wantTerm := 4; wantTerm <= 6; wantTerm++ {
		// Simulate stepping down before beginning another campaign.
		cm.state = Follower
		cm.startElection()
		if cm.currentTerm != wantTerm || cm.votedFor != cm.id || cm.state != Leader {
			t.Fatalf("state/term/vote = %s/%d/%d, want Leader/%d/%d", cm.state, cm.currentTerm, cm.votedFor, wantTerm, cm.id)
		}
	}
}

func TestBecomeFollowerResetsElectionState(t *testing.T) {
	for _, state := range []CMSState{Leader, Candidate} {
		t.Run(string(state), func(t *testing.T) {
			cm := newTestModule(t)
			cm.state, cm.votedFor = state, cm.id
			before := time.Now()
			cm.mu.Lock()
			defer cm.mu.Unlock()
			cm.becomeFollower(8)
			if cm.state != Follower || cm.currentTerm != 8 || cm.votedFor != -1 {
				t.Errorf("state/term/vote = %s/%d/%d, want Follower/8/-1", cm.state, cm.currentTerm, cm.votedFor)
			}
			if cm.electionResetEvent.Before(before) || cm.electionResetEvent.After(time.Now()) {
				t.Errorf("election reset time = %v, want current time", cm.electionResetEvent)
			}
		})
	}
}

func TestStartLeaderUpdatesState(t *testing.T) {
	cm := newTestModule(t)
	cm.state, cm.votedFor = Candidate, cm.id
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.startLeader()
	if cm.state != Leader {
		t.Errorf("state = %s, want Leader", cm.state)
	}
	if cm.currentTerm != 3 || cm.votedFor != cm.id {
		t.Errorf("term/vote changed to %d/%d, want 3/%d", cm.currentTerm, cm.votedFor, cm.id)
	}
}

func TestElectionTimerStartsElectionWhenAlreadyExpired(t *testing.T) {
	for _, state := range []CMSState{Follower, Candidate} {
		t.Run(string(state), func(t *testing.T) {
			cm := newTestModule(t)
			cm.state = state
			cm.electionResetEvent = time.Now().Add(-time.Second)
			done := make(chan struct{})
			go func() { cm.runElectionTimer(); close(done) }()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("expired election timer did not return")
			}
			cm.mu.Lock()
			defer cm.mu.Unlock()
			if cm.state != Leader || cm.currentTerm != 4 || cm.votedFor != cm.id {
				t.Errorf("state/term/vote = %s/%d/%d, want Leader/4/%d", cm.state, cm.currentTerm, cm.votedFor, cm.id)
			}
		})
	}
}

func TestElectionTimerElectsSingleNodeAfterTimeout(t *testing.T) {
	cm := newTestModule(t)
	done := make(chan struct{})
	go func() { cm.runElectionTimer(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("election timer did not expire")
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.state != Leader || cm.currentTerm != 4 || cm.votedFor != cm.id {
		t.Errorf("state/term/vote = %s/%d/%d, want Leader/4/%d", cm.state, cm.currentTerm, cm.votedFor, cm.id)
	}
}

func TestElectionTimerStopsForLeader(t *testing.T) {
	cm := newTestModule(t)
	cm.state = Leader
	cm.electionResetEvent = time.Now().Add(-time.Second)
	done := make(chan struct{})
	go func() { cm.runElectionTimer(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("leader election timer did not return")
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.state != Leader || cm.currentTerm != 3 {
		t.Errorf("state/term = %s/%d, want Leader/3", cm.state, cm.currentTerm)
	}
}
