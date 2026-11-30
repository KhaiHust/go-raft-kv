package raft

type CMSState string

const (
	Leader    CMSState = "Leader"
	Follower  CMSState = "Follower"
	Candidate CMSState = "Candidate"
	Dead      CMSState = "Dead"
)
