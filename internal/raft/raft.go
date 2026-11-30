package raft

import (
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/KhaiHust/raft-kv/internal/server"
)

type ConsensusModule struct {
	mu sync.Mutex

	id          int
	peerIds     []int
	currentTerm int
	votedFor    int
	state       CMSState

	electionResetEvent time.Time

	server server.IServer
}

func (cm *ConsensusModule) runElectionTimer() {
	timeoutDuration := cm.electionTimeout()
	cm.mu.Lock()
	termStarted := cm.currentTerm
	cm.mu.Unlock()

	log.Printf("Node %d: Starting election timer for term %d with timeout %v", cm.id, termStarted, timeoutDuration)

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		<-ticker.C
		cm.mu.Lock()
		if cm.state != Candidate && cm.state != Follower {
			log.Printf("Node %d: Election timer stopped, state is %s", cm.id, cm.state)
			cm.mu.Unlock()
			return
		}

		if cm.currentTerm != termStarted {
			log.Printf("Node %d: Term changed from %d to %d, stopping election timer", cm.id, termStarted, cm.currentTerm)
			cm.mu.Unlock()
			return
		}

		if elapsed := time.Since(cm.electionResetEvent); elapsed >= timeoutDuration {
			log.Printf("Node %d: Election timeout reached for term %d, starting election", cm.id, cm.currentTerm)
			cm.startElection()
			cm.mu.Unlock()
			return
		}

		cm.mu.Unlock()
	}
}

func (cm *ConsensusModule) startElection() {
	cm.state = Candidate
	cm.currentTerm++
	savedCurrentTerm := cm.currentTerm
	cm.electionResetEvent = time.Now()

	cm.votedFor = cm.id

	log.Printf("Node %d: becoming candidate for term %d", cm.id, savedCurrentTerm)

	votesReceived := 1 // vote for self
	if votesReceived*2 > len(cm.peerIds)+1 {
		log.Printf("Node %d: received majority votes, becoming leader for term %d", cm.id, savedCurrentTerm)
		cm.startLeader()
		return
	}

	for _, peerId := range cm.peerIds {
		go func(peerId int) {
			args := RequestVoteArgs{
				Term:        savedCurrentTerm,
				CandidateId: cm.id,
			}

			var reply RequestVoteReply
			log.Printf("Node %d: sending RequestVote to peer %d", cm.id, peerId)
			if err := cm.server.Call(peerId, "raft.RequestVote", &args, &reply); err == nil {
				cm.mu.Lock()
				defer cm.mu.Unlock()

				log.Printf("Node %d: received RequestVote to peer %d", cm.id, peerId)

				if cm.state == Dead {
					return
				}
				if reply.Term > cm.currentTerm {
					log.Printf("Node %d: peer %d has higher term %d, stepping down", cm.id, peerId, reply.Term)
					cm.becomeFollower(reply.Term)
					return
				}

				if cm.state != Candidate || cm.currentTerm != savedCurrentTerm {
					log.Printf("Node %d: no longer candidate or term changed, ignoring vote from peer %d", cm.id, peerId)
					return
				}

				if reply.Term != savedCurrentTerm || !reply.VoteGranted {
					log.Printf("Node %d: peer %d did not grant vote for term %d", cm.id, peerId, savedCurrentTerm)
					return
				}

				votesReceived++

				if votesReceived*2 > len(cm.peerIds)+1 {
					log.Printf("Node %d: received majority votes, becoming leader for term %d", cm.id, savedCurrentTerm)
					cm.startLeader()
					return
				}

			}

		}(peerId)
	}

	go cm.runElectionTimer()
}

func (cm *ConsensusModule) startLeader() {
	cm.state = Leader
	leaderTerm := cm.currentTerm
	log.Printf("Node %d: became leader for term %d", cm.id, cm.currentTerm)

	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()

		for {
			cm.sendHeartbeatsFromLeader()
			<-ticker.C

			cm.mu.Lock()
			if cm.state != Leader || cm.currentTerm != leaderTerm {
				cm.mu.Unlock()
				return
			}
			cm.mu.Unlock()
		}
	}()

}

func (cm *ConsensusModule) sendHeartbeatsFromLeader() {
	cm.mu.Lock()
	if cm.state != Leader {
		cm.mu.Unlock()
		return
	}
	savedCurrentTerm := cm.currentTerm
	cm.mu.Unlock()

	for _, peerId := range cm.peerIds {
		args := AppendEntriesArgs{
			Term:     savedCurrentTerm,
			LeaderId: cm.id,
		}
		go func(peerId int) {
			var reply AppendEntriesReply
			log.Printf("Node %d: sending heartbeat to peer %d", cm.id, peerId)
			if err := cm.server.Call(peerId, "raft.AppendEntries", &args, &reply); err == nil {
				cm.mu.Lock()
				defer cm.mu.Unlock()
				log.Printf("Node %d: received heartbeat reply from peer %d", cm.id, peerId)

				if cm.state == Dead {
					return
				}

				if reply.Term > cm.currentTerm {
					log.Printf("Node %d: peer %d has higher term %d, stepping down", cm.id, peerId, reply.Term)
					cm.becomeFollower(reply.Term)
					return
				}
			}
		}(peerId)
	}
}

func (cm *ConsensusModule) becomeFollower(term int) {
	cm.state = Follower
	if term == cm.currentTerm {
		log.Printf("Node %d: stepping down to follower for higher term %d", cm.id, term)
	} else {
		cm.votedFor = -1
	}
	cm.currentTerm = term

	cm.electionResetEvent = time.Now()

	log.Printf("Node %d: became follower for term %d", cm.id, term)
	go cm.runElectionTimer()

}
func (cm *ConsensusModule) electionTimeout() time.Duration {
	// Randomized election timeout between 150ms and 300ms
	return time.Duration(150+rand.Intn(150)) * time.Millisecond
}

func (cm *ConsensusModule) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.state == Dead {
		return nil
	}

	if args.Term > cm.currentTerm {
		log.Printf("Node %d: received RequestVote with higher term %d, stepping down", cm.id, args.Term)
		cm.becomeFollower(args.Term)

	}

	if args.Term == cm.currentTerm && (cm.votedFor == -1 || cm.votedFor == args.CandidateId) {
		reply.VoteGranted = true
		cm.votedFor = args.CandidateId
		cm.electionResetEvent = time.Now()
	} else {
		reply.VoteGranted = false
	}
	reply.Term = cm.currentTerm
	log.Printf("Node %d: received RequestVote from peer %d", cm.id, args.CandidateId)
	return nil
}

func (cm *ConsensusModule) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.state == Dead {
		return nil
	}

	if args.Term > cm.currentTerm {
		log.Printf("Node %d: received AppendEntries with higher term %d, stepping down", cm.id, args.Term)
		cm.becomeFollower(args.Term)
	}

	reply.Success = false
	if args.Term == cm.currentTerm {
		if cm.state != Follower {
			cm.becomeFollower(args.Term)
		}
		cm.electionResetEvent = time.Now()
		reply.Success = true
	}

	reply.Term = cm.currentTerm
	log.Printf("Node %d: received AppendEntries from peer %d", cm.id, args.LeaderId)
	return nil
}
