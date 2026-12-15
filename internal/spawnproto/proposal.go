// Package spawnproto holds the in-process channel types between norn and
// node-spawn-control.
package spawnproto

type SpawnProposal struct {
	CandidateID string
	Reply       chan SpawnDecision
}

// SpawnDecision: the node agrees while its active list has a free slot.
type SpawnDecision struct {
	Agree bool
}

// SpawnCompleted is a fire-and-forget notification: norn already knows the
// child's address (it picked the port before exec, or took it from the
// biome's offer) and doesn't wait for a reply.
type SpawnCompleted struct {
	CandidateID string
	Address     string
}

// SpawnSignal is sent by node-spawn-control to norn when the node's need for
// more children changes: SignalPause when its active list is full,
// SignalResume when a slot frees up.
type SpawnSignal int

const (
	SignalPause SpawnSignal = iota + 1
	SignalResume
)
