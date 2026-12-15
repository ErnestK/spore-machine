// Package activelist keeps the node's active list: it pings neighbours,
// searches for new ones while the list is below the threshold, accepts and
// evicts, and writes every change to the link journal.
package activelist

import (
	"context"
	"crypto/ed25519"
	"log"
	"math/rand/v2"
	"sort"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"

	"sporemachine/internal/linkjournal"
	"sporemachine/internal/passivegraph"
	"sporemachine/internal/rpcclient"
	"sporemachine/internal/sporepb"
)

const (
	defaultSize             = 5
	defaultThresholdPercent = 60
	// forceGraphPercent: force is sent once this share of all leaves has been
	// asked and the list is still below the threshold.
	forceGraphPercent = 60
	pingInterval      = 5 * time.Second
	pingMisses        = 3
	pingTimeout       = 2 * time.Second
	searchStep        = 5 * time.Second
	rpcTimeout        = 5 * time.Second
)

// Dialer opens a client to another node; rpcclient.Dial in production.
type Dialer func(addr string) (sporepb.NodeServiceClient, *grpc.ClientConn, error)

// Config is what the list gets at node start.
type Config struct {
	SelfID           string
	SelfAddress      string
	PrivateKey       ed25519.PrivateKey
	Graph            *passivegraph.Graph
	Journal          *linkjournal.Journal
	Size             int32              // Genesis active_list_size, 0 = 5
	ThresholdPercent int32              // Genesis active_threshold_percent, 0 = 60
	Parent           *passivegraph.Peer // a child's first neighbour; nil for the first node
	Dial             Dialer             // nil = rpcclient.Dial
}

// List owns the active list under one mutex. Under the mutex only decisions,
// journal writes and the own-leaf update happen; network calls are made after
// it is released. Lock order: List -> passivegraph.Graph -> linkjournal.Journal.
type List struct {
	mu         sync.Mutex
	neighbours map[string]string // node_id -> address
	misses     map[string]int
	asked      map[string]bool // asked "befriend?" in the current search

	selfID      string
	selfAddress string
	priv        ed25519.PrivateKey
	graph       *passivegraph.Graph
	journal     *linkjournal.Journal
	size        int
	threshold   int
	dial        Dialer
	wake        chan struct{}

	pingInterval time.Duration
	searchStep   time.Duration
}

func New(cfg Config) *List {
	size := int(cfg.Size)
	if size <= 0 {
		size = defaultSize
	}
	pct := int(cfg.ThresholdPercent)
	if pct <= 0 {
		pct = defaultThresholdPercent
	}
	dial := cfg.Dial
	if dial == nil {
		dial = rpcclient.Dial
	}
	l := &List{
		neighbours:   make(map[string]string),
		misses:       make(map[string]int),
		asked:        make(map[string]bool),
		selfID:       cfg.SelfID,
		selfAddress:  cfg.SelfAddress,
		priv:         cfg.PrivateKey,
		graph:        cfg.Graph,
		journal:      cfg.Journal,
		size:         size,
		threshold:    ceilPercent(size, pct),
		dial:         dial,
		wake:         make(chan struct{}, 1),
		pingInterval: pingInterval,
		searchStep:   searchStep,
	}
	if p := cfg.Parent; p != nil {
		// The child starts with its parent; the own leaf already lists it
		// (passivegraph.New with Links = [parent]).
		l.neighbours[p.ID] = p.Address
		l.journal.Append(sporepb.LinkEvent_LINK_ADD, p.ID, linkjournal.DetailBornFrom)
	}
	l.wakeSearch()
	return l
}

// SetTimingForTest shortens the ping and search intervals.
func (l *List) SetTimingForTest(ping, search time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pingInterval = ping
	l.searchStep = search
}

// ceilPercent is ceil(n * pct / 100).
func ceilPercent(n, pct int) int {
	return (n*pct + 99) / 100
}

// Threshold is the "at risk" link count: ceil(size * percent / 100).
func (l *List) Threshold() int { return l.threshold }

// Neighbours returns the current active neighbours, sorted by id.
func (l *List) Neighbours() []passivegraph.Peer {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peersLocked()
}

func (l *List) peersLocked() []passivegraph.Peer {
	out := make([]passivegraph.Peer, 0, len(l.neighbours))
	for id, addr := range l.neighbours {
		out = append(out, passivegraph.Peer{ID: id, Address: addr})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// IsNeighbour reports whether id is in the active list.
func (l *List) IsNeighbour(id string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.neighbours[id]
	return ok
}

// HasFreeSlot is what spawn control asks before agreeing to a spawn: the
// child's first link is to its parent, so the parent needs a free slot.
func (l *List) HasFreeSlot() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.neighbours) < l.size
}

func (l *List) wakeSearch() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *List) idsLocked() []string {
	ids := make([]string, 0, len(l.neighbours))
	for id := range l.neighbours {
		ids = append(ids, id)
	}
	return ids
}

// addLocked adds a neighbour, journals it and republishes the own leaf.
func (l *List) addLocked(id, addr, detail string) {
	l.neighbours[id] = addr
	delete(l.misses, id)
	l.journal.Append(sporepb.LinkEvent_LINK_ADD, id, detail)
	l.graph.SetLinks(l.idsLocked())
	if len(l.neighbours) >= l.threshold {
		l.asked = make(map[string]bool)
	}
}

// removeLocked drops a neighbour, journals it, republishes the own leaf and
// wakes the search when the list fell below the threshold.
func (l *List) removeLocked(id, detail string) {
	if _, ok := l.neighbours[id]; !ok {
		return
	}
	delete(l.neighbours, id)
	delete(l.misses, id)
	l.journal.Append(sporepb.LinkEvent_LINK_REMOVE, id, detail)
	l.graph.SetLinks(l.idsLocked())
	if len(l.neighbours) < l.threshold {
		l.wakeSearch()
	}
}

// pickEvictLocked chooses a neighbour (not except) to evict. With full=true
// only neighbours whose leaf shows a full list qualify (non-force befriend);
// otherwise the one with the most links wins (force, own child). Ties are
// random. Link counts come from leaves and may lag; that is harmless, the
// worst case is a slightly suboptimal eviction.
func (l *List) pickEvictLocked(except string, full bool) (string, string, bool) {
	best := -1
	var cands []string
	for id := range l.neighbours {
		if id == except {
			continue
		}
		n, _ := l.graph.LinkCount(id)
		if full {
			if n < l.size {
				continue
			}
			cands = append(cands, id)
			continue
		}
		switch {
		case n > best:
			best = n
			cands = []string{id}
		case n == best:
			cands = append(cands, id)
		}
	}
	if len(cands) == 0 {
		return "", "", false
	}
	sort.Strings(cands)
	id := cands[rand.IntN(len(cands))]
	return id, l.neighbours[id], true
}

// AddChild is called on SpawnCompleted. The slot is re-checked: an incoming
// befriend may have taken it during the install; then the parent evicts the
// neighbour with the most links for its child.
func (l *List) AddChild(ctx context.Context, id, addr string) {
	l.mu.Lock()
	if _, ok := l.neighbours[id]; ok {
		l.mu.Unlock()
		return
	}
	var evictID, evictAddr string
	if len(l.neighbours) >= l.size {
		evictID, evictAddr, _ = l.pickEvictLocked(id, false)
		l.removeLocked(evictID, linkjournal.DetailEvicted)
	}
	l.addLocked(id, addr, linkjournal.DetailGaveBirth)
	l.mu.Unlock()
	if evictID != "" {
		go l.sendDisconnect(ctx, evictID, evictAddr)
	}
}

// --- signatures -------------------------------------------------------------

func pingPayload(toID string, isNeighbour bool) []byte {
	return []byte("ping|" + toID + "|" + strconv.FormatBool(isNeighbour))
}

func befriendPayload(r *sporepb.BefriendRequest) []byte {
	return []byte("befriend|" + r.GetFromNodeId() + "|" + r.GetFromAddress() + "|" + r.GetToNodeId() + "|" + strconv.FormatBool(r.GetForce()))
}

func befriendRespPayload(toID string, accepted bool) []byte {
	return []byte("befriend-resp|" + toID + "|" + strconv.FormatBool(accepted))
}

func disconnectPayload(fromID, toID string) []byte {
	return []byte("disconnect|" + fromID + "|" + toID)
}

func (l *List) verifyFrom(id string, payload, sig []byte) bool {
	key, ok := l.graph.PublicKey(id)
	return ok && len(key) == ed25519.PublicKeySize && ed25519.Verify(key, payload, sig)
}

// --- ping -------------------------------------------------------------------

// HandlePing answers is_neighbour from the list; it changes nothing.
func (l *List) HandlePing(req *sporepb.PingRequest) *sporepb.PingResponse {
	isN := l.IsNeighbour(req.GetFromNodeId())
	return &sporepb.PingResponse{
		IsNeighbour: isN,
		Signature:   ed25519.Sign(l.priv, pingPayload(req.GetFromNodeId(), isN)),
	}
}

// RunPing is one persistent goroutine: every pingInterval, one goroutine per
// neighbour sends Ping and records the outcome.
func (l *List) RunPing(ctx context.Context) {
	l.mu.Lock()
	interval := l.pingInterval
	l.mu.Unlock()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			l.PingAll(ctx)
		}
	}
}

// PingAll pings every neighbour once and waits for all answers.
func (l *List) PingAll(ctx context.Context) {
	var wg sync.WaitGroup
	for _, p := range l.Neighbours() {
		wg.Add(1)
		go func(p passivegraph.Peer) {
			defer wg.Done()
			l.pingOne(ctx, p)
		}(p)
	}
	wg.Wait()
}

func (l *List) pingOne(ctx context.Context, p passivegraph.Peer) {
	answered, isN := false, false
	client, conn, err := l.dial(p.Address)
	if err == nil {
		rctx, cancel := context.WithTimeout(ctx, pingTimeout)
		resp, err := client.Ping(rctx, &sporepb.PingRequest{FromNodeId: l.selfID})
		cancel()
		_ = conn.Close()
		if err == nil && l.verifyFrom(p.ID, pingPayload(l.selfID, resp.GetIsNeighbour()), resp.GetSignature()) {
			answered, isN = true, resp.GetIsNeighbour()
		}
	}
	if ctx.Err() != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, still := l.neighbours[p.ID]; !still {
		return
	}
	switch {
	case answered && isN:
		l.misses[p.ID] = 0
	case answered:
		l.removeLocked(p.ID, linkjournal.DetailNotNeighbour)
	default:
		l.misses[p.ID]++
		if l.misses[p.ID] >= pingMisses {
			l.removeLocked(p.ID, linkjournal.DetailPingTimeout)
		}
	}
}

// --- search -----------------------------------------------------------------

// RunSearch is one persistent goroutine: while the list is below the
// threshold it makes one step every searchStep, or at once when woken.
func (l *List) RunSearch(ctx context.Context) {
	l.mu.Lock()
	step := l.searchStep
	l.mu.Unlock()
	t := time.NewTicker(step)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-l.wake:
		}
		l.SearchStep(ctx)
	}
}

// SearchStep makes one search step: ask a random not-yet-asked live leaf, or
// force a random live non-neighbour once enough of the graph has been asked.
func (l *List) SearchStep(ctx context.Context) {
	l.mu.Lock()
	if len(l.neighbours) >= l.threshold {
		l.asked = make(map[string]bool)
		l.mu.Unlock()
		return
	}
	notNeighbours := map[string]bool{}
	for id := range l.neighbours {
		notNeighbours[id] = true
	}
	excludeAsked := map[string]bool{}
	for id := range notNeighbours {
		excludeAsked[id] = true
	}
	for id := range l.asked {
		excludeAsked[id] = true
	}
	askedCount := len(l.asked)
	l.mu.Unlock()

	// Birth leaves (version 0) are skipped: otherwise a parent below the
	// threshold befriends its own child before SpawnCompleted and the link
	// is journaled as friend_accepted instead of gave_birth.
	others := l.graph.LivePeers(notNeighbours)
	if len(others) == 0 {
		return // tiny graph: wait for gossip to bring leaves
	}
	candidates := l.graph.LivePeers(excludeAsked)
	forceAt := ceilPercent(l.graph.LeafCount(), forceGraphPercent)
	// Force also when every candidate has been asked: in a small graph the
	// node itself and its neighbours can be more than 40% of all leaves, and
	// the 60% mark would never be reached.
	if askedCount >= forceAt || len(candidates) == 0 {
		p := others[rand.IntN(len(others))]
		l.befriend(ctx, p, true)
		return
	}
	p := candidates[rand.IntN(len(candidates))]
	l.befriend(ctx, p, false)
}

// befriend sends Befriend to p and records the outcome.
func (l *List) befriend(ctx context.Context, p passivegraph.Peer, force bool) {
	req := &sporepb.BefriendRequest{
		FromNodeId:  l.selfID,
		FromAddress: l.selfAddress,
		ToNodeId:    p.ID,
		Force:       force,
		SenderLeaf:  l.graph.OwnLeaf(),
	}
	req.Signature = ed25519.Sign(l.priv, befriendPayload(req))

	accepted := false
	client, conn, err := l.dial(p.Address)
	if err == nil {
		rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		resp, err := client.Befriend(rctx, req)
		cancel()
		_ = conn.Close()
		accepted = err == nil && resp.GetAccepted() &&
			l.verifyFrom(p.ID, befriendRespPayload(l.selfID, true), resp.GetSignature())
	}

	detail := linkjournal.DetailFriendAccepted
	if force {
		detail = linkjournal.DetailForce
	}
	l.mu.Lock()
	if !accepted {
		l.asked[p.ID] = true
		l.mu.Unlock()
		return
	}
	if _, ok := l.neighbours[p.ID]; ok {
		l.mu.Unlock()
		return
	}
	if len(l.neighbours) >= l.size {
		// The slots filled up while we were asking: we cannot keep the link.
		l.mu.Unlock()
		go l.sendDisconnect(ctx, p.ID, p.Address)
		return
	}
	l.addLocked(p.ID, p.Address, detail)
	l.mu.Unlock()
}

// HandleBefriend answers an incoming "befriend?" or force. A free slot is
// always given; force evicts the neighbour with the most links; a plain
// request only evicts a neighbour whose own list is full.
func (l *List) HandleBefriend(ctx context.Context, req *sporepb.BefriendRequest) *sporepb.BefriendResponse {
	from := req.GetFromNodeId()
	reject := &sporepb.BefriendResponse{Accepted: false, Signature: ed25519.Sign(l.priv, befriendRespPayload(from, false))}
	if req.GetToNodeId() != l.selfID || from == "" || from == l.selfID {
		return reject
	}
	if !l.verifySender(req) {
		return reject
	}

	l.mu.Lock()
	var evictID, evictAddr string
	accepted := true
	detail := linkjournal.DetailFriendAccepted
	if req.GetForce() {
		detail = linkjournal.DetailForce
	}
	_, already := l.neighbours[from]
	switch {
	case already:
		// Already a neighbour (e.g. two crossing befriends): one link only.
	case len(l.neighbours) < l.size:
		l.addLocked(from, req.GetFromAddress(), detail)
	case req.GetForce():
		evictID, evictAddr, _ = l.pickEvictLocked(from, false)
		l.removeLocked(evictID, linkjournal.DetailEvicted)
		l.addLocked(from, req.GetFromAddress(), detail)
	default:
		var ok bool
		evictID, evictAddr, ok = l.pickEvictLocked(from, true)
		if ok {
			l.removeLocked(evictID, linkjournal.DetailEvicted)
			l.addLocked(from, req.GetFromAddress(), detail)
		} else {
			accepted = false
		}
	}
	l.mu.Unlock()

	if evictID != "" {
		go l.sendDisconnect(context.WithoutCancel(ctx), evictID, evictAddr)
	}
	if !accepted {
		return reject
	}
	return &sporepb.BefriendResponse{Accepted: true, Signature: ed25519.Sign(l.priv, befriendRespPayload(from, true))}
}

// verifySender checks the request signature. With the sender's leaf already
// in the graph its key is used and sender_leaf is just another incoming leaf;
// without it the key comes from sender_leaf itself, which is then stored
// (accepted risk: a node unknown to us vouches for its own key, so the
// first contact is trust-on-first-use).
func (l *List) verifySender(req *sporepb.BefriendRequest) bool {
	from := req.GetFromNodeId()
	payload := befriendPayload(req)
	if _, known := l.graph.PublicKey(from); known {
		if !l.verifyFrom(from, payload, req.GetSignature()) {
			return false
		}
		if sl := req.GetSenderLeaf(); sl != nil {
			l.graph.Accept(sl)
		}
		return true
	}
	sl := req.GetSenderLeaf()
	if sl.GetBody().GetNodeId() != from || sl.GetBody().GetVersion() == 0 {
		return false
	}
	key := ed25519.PublicKey(sl.GetBody().GetPublicKey())
	if len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, payload, req.GetSignature()) {
		return false
	}
	return l.graph.Accept(sl)
}

// --- disconnect -------------------------------------------------------------

// HandleDisconnect removes the sender if the signature is valid and it is a
// neighbour; otherwise it is ignored.
func (l *List) HandleDisconnect(req *sporepb.DisconnectRequest) {
	from := req.GetFromNodeId()
	if req.GetToNodeId() != l.selfID {
		return
	}
	if !l.verifyFrom(from, disconnectPayload(from, l.selfID), req.GetSignature()) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.removeLocked(from, linkjournal.DetailEvicted)
}

func (l *List) sendDisconnect(ctx context.Context, id, addr string) {
	client, conn, err := l.dial(addr)
	if err != nil {
		return
	}
	defer conn.Close()
	rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if _, err := client.Disconnect(rctx, &sporepb.DisconnectRequest{
		FromNodeId: l.selfID,
		ToNodeId:   id,
		Signature:  ed25519.Sign(l.priv, disconnectPayload(l.selfID, id)),
	}); err != nil {
		log.Printf("activelist: disconnect %s: %v", id, err)
	}
}
