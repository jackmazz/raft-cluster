/*
Questions for Office Hours?
1) I am processing each message one at a time. I don't think this is correct. (it is)
2) When will GET_VALUE / SET_VALUE wait for a commit? (Only SET_VALUE will wait until the value commits)
3) When will GET_VALUE / SET_VALUE fail? (When they are 'badly formed', or when GET_VALUE's key couldn't be found)
*/

/* ==================================================================================================== */

package impl

import (
	"fmt"
	"net"
	"sync"
	"time"

	"cse586.raftm/api"
	"cse586.raftm/given/server"
)

/* ==================================================================================================== */

const (
	followerRole  = 0
	candidateRole = 1
	leaderRole    = 2

	debugMode = false
)

type RafTMServer struct {
	id             int32
	address        *net.UDPAddr
	log            []*api.LogEntry
	state          map[string][]byte
	currentRole    int32
	currentLeader  string
	currentTerm    int32
	currentVotes   int32
	votedFor       *int32
	commitIndex    int32
	lastApplied    int32
	nextIndices    []int32
	matchedIndices []int32
	config         *api.ClusterConfig
	handle         *server.Handle
	transChannel   chan *server.Message
	mutex          *sync.Mutex
	isShutdown     bool
}

/* ==================================================================================================== */

func NewRafTMServer(id int, config *api.ClusterConfig) (*RafTMServer, error) {
	handle, err := server.New(config.Servers[id])
	if err != nil {
		return nil, err
	}

	rafTMServer := new(RafTMServer)
	rafTMServer.id = int32(id)
	rafTMServer.address = config.Servers[id]
	rafTMServer.log = append(make([]*api.LogEntry, 0, 1), makeDefaultEntry())
	rafTMServer.state = make(map[string][]byte)
	rafTMServer.currentRole = followerRole
	rafTMServer.currentLeader = ""
	rafTMServer.currentTerm = 0
	rafTMServer.votedFor = nil
	rafTMServer.commitIndex = 0
	rafTMServer.lastApplied = 0
	rafTMServer.nextIndices = make([]int32, len(config.Servers))
	rafTMServer.matchedIndices = make([]int32, len(config.Servers))
	rafTMServer.config = config
	rafTMServer.handle = handle
	rafTMServer.transChannel = make(chan *server.Message)
	rafTMServer.mutex = &sync.Mutex{}
	rafTMServer.isShutdown = false

	go func() {
		for {
			rafTMServer.mutex.Lock()
			exit := rafTMServer.isShutdown
			role := rafTMServer.currentRole
			rafTMServer.mutex.Unlock()

			if exit {
				return
			}

			switch role {
			case followerRole:
				rafTMServer.followerProcedure()
			case candidateRole:
				rafTMServer.candidateProcedure()
			case leaderRole:
				rafTMServer.leaderProcedure()
			}
		}
	}()

	return rafTMServer, nil
}

func (rafTMServer *RafTMServer) Shutdown() error {
	rafTMServer.mutex.Lock()
	defer rafTMServer.mutex.Unlock()

	rafTMServer.debugPrintf("Shutting down\n")

	if rafTMServer.isShutdown {
		return fmt.Errorf("server was shutdown")
	}

	rafTMServer.isShutdown = true
	close(rafTMServer.transChannel)
	return rafTMServer.handle.Close()
}

func (rafTMServer *RafTMServer) Committed() (int, error) {
	rafTMServer.mutex.Lock()
	defer rafTMServer.mutex.Unlock()

	if rafTMServer.isShutdown {
		return 0, fmt.Errorf("server was shutdown")
	}

	return int(rafTMServer.commitIndex), nil
}

func (rafTMServer *RafTMServer) GetEntry(n int) (entry *api.LogEntry, term int32, err error) {
	rafTMServer.mutex.Lock()
	defer rafTMServer.mutex.Unlock()

	if rafTMServer.isShutdown {
		return nil, 0, fmt.Errorf("server was shutdown")
	}

	index := int32(n)
	if index == 0 {
		return nil, 0, fmt.Errorf("entry %v doesn't exist", index)
	}
	if index > rafTMServer.commitIndex {
		return nil, 0, fmt.Errorf("entry %v wasn't committed", index)
	}

	entry = rafTMServer.log[index]
	return entry, entry.Term, nil
}

func (rafTMServer *RafTMServer) GetValue(key string) ([]byte, error) {
	rafTMServer.mutex.Lock()
	defer rafTMServer.mutex.Unlock()

	if rafTMServer.isShutdown {
		return nil, fmt.Errorf("server was shutdown")
	}

	value, ok := rafTMServer.state[key]
	if !ok {
		return nil, fmt.Errorf("key not found")
	}

	return value, nil
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) sendAppend(id int32, address net.Addr) {
	rafTMServer.debugPrintf("Sending APPEND to %v\n", id)

	prevIndex := rafTMServer.nextIndices[id] - 1

	message := api.RafTMMessage{}
	message.Type = api.MessageType_APPEND
	message.Sender = rafTMServer.id
	message.Term = rafTMServer.currentTerm
	message.PrevIndex = prevIndex
	message.PrevTerm = rafTMServer.log[prevIndex].Term
	message.Entries = make([]*api.LogEntry, 0, 1)
	message.Entries = append(message.Entries, rafTMServer.log[prevIndex+1:]...)
	message.Committed = rafTMServer.commitIndex

	rafTMServer.handle.Send(&message, address)
}

func (rafTMServer *RafTMServer) processAppend(message *server.Message) {
	rafTMServer.debugPrintf("Sending APPEND_REPLY to %v\n", message.M.Sender)

	lastIndex := int32(len(rafTMServer.log)) - 1

	reply := api.RafTMMessage{}
	reply.Type = api.MessageType_APPEND_REPLY
	reply.Sender = rafTMServer.id
	reply.Term = rafTMServer.currentTerm
	reply.PrevIndex = lastIndex
	reply.PrevTerm = rafTMServer.log[lastIndex].Term
	defer rafTMServer.handle.Send(&reply, message.A)

	if message.M.Term < rafTMServer.currentTerm {
		reply.Success = false
		return
	}

	if message.M.PrevIndex > lastIndex {
		reply.Success = false
		return
	}

	if message.M.PrevIndex >= 0 && message.M.PrevTerm != rafTMServer.log[message.M.PrevIndex].Term {
		reply.Success = false
		return
	}

	if message.M.PrevIndex < lastIndex {
		rafTMServer.log = rafTMServer.log[:message.M.PrevIndex+1]
	}

	rafTMServer.log = append(rafTMServer.log, message.M.Entries...)
	lastIndex = int32(len(rafTMServer.log)) - 1

	if message.M.Committed > rafTMServer.commitIndex {
		if message.M.Committed < lastIndex {
			rafTMServer.commitIndex = message.M.Committed
		} else {
			rafTMServer.commitIndex = lastIndex
		}
	}
	rafTMServer.updateState()

	reply.PrevIndex = lastIndex
	reply.PrevTerm = rafTMServer.log[lastIndex].Term
	reply.Success = true
}

func (rafTMServer *RafTMServer) processAppendReply(message *server.Message) {
	rafTMServer.debugPrintf("Received APPEND_REPLY from %v\n", message.M.Sender)

	if !message.M.Success {
		rafTMServer.nextIndices[message.M.Sender]--
		rafTMServer.sendAppend(message.M.Sender, message.A)
		return
	}

	rafTMServer.nextIndices[message.M.Sender] = message.M.PrevIndex + 1
	rafTMServer.matchedIndices[message.M.Sender] = message.M.PrevIndex
	rafTMServer.updateCommitIndex()
	rafTMServer.updateState()
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) sendVoteRequest(id int32, address net.Addr) {
	rafTMServer.debugPrintf("Sending VOTE_REQUEST to %v\n", id)

	lastIndex := int32(len(rafTMServer.log)) - 1

	message := api.RafTMMessage{}
	message.Type = api.MessageType_VOTE_REQUEST
	message.Sender = rafTMServer.id
	message.Term = rafTMServer.currentTerm
	message.PrevIndex = lastIndex
	message.PrevTerm = rafTMServer.log[lastIndex].Term

	rafTMServer.handle.Send(&message, address)
}

func (rafTMServer *RafTMServer) processVoteRequest(message *server.Message) {
	rafTMServer.debugPrintf("Sending VOTE_REPLY to %v\n", message.M.Sender)

	reply := api.RafTMMessage{}
	reply.Type = api.MessageType_VOTE_REPLY
	reply.Sender = rafTMServer.id
	reply.Term = rafTMServer.currentTerm
	defer rafTMServer.handle.Send(&reply, message.A)

	if message.M.Term < rafTMServer.currentTerm {
		reply.Success = false
		return
	}

	if rafTMServer.votedFor != nil && message.M.Sender != *rafTMServer.votedFor {
		reply.Success = false
		return
	}

	lastIndex := int32(len(rafTMServer.log)) - 1
	lastTerm := rafTMServer.log[lastIndex].Term

	if message.M.PrevIndex < lastIndex || message.M.PrevTerm < lastTerm {
		reply.Success = false
		return
	}

	reply.Success = true
}

func (rafTMServer *RafTMServer) processVoteReply(message *server.Message) {
	rafTMServer.debugPrintf("Received VOTE_REPLY from %v\n", message.M.Sender)

	if message.M.Success {
		rafTMServer.currentVotes++
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) processGetValue(message *server.Message) {
	rafTMServer.debugPrintf("Acknowledging GET_VALUE for sequence %v\n", message.M.Sequence)

	entry := &api.LogEntry{}
	entry.Key = message.M.Entries[0].Key

	reply := api.RafTMMessage{}
	reply.Type = api.MessageType_ACK
	reply.Sequence = message.M.Sequence
	reply.Entries = make([]*api.LogEntry, 0)
	defer rafTMServer.handle.Send(&reply, message.A)

	value, ok := rafTMServer.state[entry.Key]
	if !ok {
		reply.Success = false
		return
	}

	entry.Value = value
	reply.Success = true
	reply.Entries = append(reply.Entries, entry)
}

func (rafTMServer *RafTMServer) processSetValue(message *server.Message) {
	rafTMServer.debugPrintf("Acknowledging SET_VALUE for sequence %v\n", message.M.Sequence)

	entry := &api.LogEntry{}
	entry.Term = rafTMServer.currentTerm
	entry.Key = message.M.Entries[0].Key
	entry.Value = message.M.Entries[0].Value
	rafTMServer.log = append(rafTMServer.log, entry)

	go func(key string) {
		for {
			rafTMServer.mutex.Lock()
			exit := rafTMServer.isShutdown
			_, ok := rafTMServer.state[key]
			rafTMServer.mutex.Unlock()

			if exit {
				return
			}

			if ok {
				break
			}
		}

		entry := &api.LogEntry{}
		entry.Key = key

		reply := api.RafTMMessage{}
		reply.Type = api.MessageType_ACK
		reply.Sequence = message.M.Sequence
		reply.Success = true
		reply.Entries = append(reply.Entries, entry)
		rafTMServer.handle.Send(&reply, message.A)
	}(entry.Key)
}

func (rafTMServer *RafTMServer) sendRedirect(address net.Addr, sequence int32) {
	rafTMServer.debugPrintf("Sending REDIRECT for sequence %v\n", sequence)

	go func() {
		leader := ""
		for {
			rafTMServer.mutex.Lock()
			exit := rafTMServer.isShutdown
			leader = rafTMServer.currentLeader
			rafTMServer.mutex.Unlock()

			if exit {
				return
			}

			if leader != "" {
				break
			}
		}

		reply := api.RafTMMessage{}
		reply.Type = api.MessageType_REDIRECT
		reply.Sequence = sequence
		reply.Leader = leader
		rafTMServer.handle.Send(&reply, address)
	}()
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) followerProcedure() {
	defer func() { recover() }()

	rafTMServer.debugPrintf("Starting follower procedure\n")

	ticker := time.NewTicker(rafTMServer.config.Timeout())

	handleMessage := func(message *server.Message) {
		if message.M.Term > rafTMServer.currentTerm {
			rafTMServer.updateTerm(message.M.Term)
		}

		switch message.M.Type {
		case api.MessageType_APPEND:
			rafTMServer.currentLeader = message.A.String()
			rafTMServer.processAppend(message)
			ticker.Reset(rafTMServer.config.Timeout())

		case api.MessageType_VOTE_REQUEST:
			rafTMServer.processVoteRequest(message)
			ticker.Reset(rafTMServer.config.Timeout())

		case api.MessageType_GET_VALUE, api.MessageType_SET_VALUE:
			rafTMServer.sendRedirect(message.A, message.M.Sequence)
		}
	}

	for {
		exit := false
		rafTMServer.mutex.Lock()

		select {
		case message := <-rafTMServer.transChannel:
			handleMessage(message)
		case message := <-rafTMServer.handle.C:
			handleMessage(message)
		case <-ticker.C:
			rafTMServer.currentRole = candidateRole
			rafTMServer.currentLeader = ""
		}

		exit = rafTMServer.isShutdown || rafTMServer.currentRole != followerRole
		rafTMServer.mutex.Unlock()

		if exit {
			ticker.Stop()
			return
		}
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) candidateProcedure() {
	defer func() { recover() }()

	rafTMServer.debugPrintf("Starting candidate procedure\n")

	ticker := time.NewTicker(time.Millisecond)

	beginElection := func() {
		rafTMServer.updateTerm(rafTMServer.currentTerm + 1)
		rafTMServer.currentVotes++
		rafTMServer.votedFor = &rafTMServer.id

		for i, address := range rafTMServer.config.Servers {
			id := int32(i)
			if id != rafTMServer.id {
				rafTMServer.sendVoteRequest(id, address)
			}
		}

		ticker.Reset(rafTMServer.config.Timeout())
	}

	handleMessage := func(message *server.Message) {
		if message.M.Term > rafTMServer.currentTerm {
			rafTMServer.currentRole = followerRole
			rafTMServer.updateTerm(message.M.Term)
			go rafTMServer.delayMessage(message)
			return
		}

		switch message.M.Type {
		case api.MessageType_APPEND:
			if message.M.Term >= rafTMServer.currentTerm {
				rafTMServer.currentRole = followerRole
				rafTMServer.currentLeader = message.A.String()
				rafTMServer.updateTerm(message.M.Term)
				go rafTMServer.delayMessage(message)
				return
			}

		case api.MessageType_VOTE_REPLY:
			rafTMServer.processVoteReply(message)
			if rafTMServer.currentVotes >= rafTMServer.config.Quorum {
				rafTMServer.currentRole = leaderRole
				rafTMServer.currentLeader = rafTMServer.address.String()
				return
			}

		case api.MessageType_GET_VALUE, api.MessageType_SET_VALUE:
			rafTMServer.debugPrintf("Delaying client request\n")
			go rafTMServer.delayMessage(message)
		}
	}

	init := false
	for {
		exit := false
		rafTMServer.mutex.Lock()

		if !init {
			beginElection()
			init = true
		}

		select {
		case message := <-rafTMServer.handle.C:
			handleMessage(message)
		case <-ticker.C:
			beginElection()
		}

		exit = rafTMServer.isShutdown || rafTMServer.currentRole != candidateRole
		rafTMServer.mutex.Unlock()

		if exit {
			ticker.Stop()
			return
		}
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) leaderProcedure() {
	defer func() { recover() }()

	rafTMServer.debugPrintf("Starting leader procedure\n")

	ticker := time.NewTicker(time.Millisecond)

	handleMessage := func(message *server.Message) {
		if message.M.Term > rafTMServer.currentTerm {
			rafTMServer.currentRole = followerRole
			rafTMServer.currentLeader = ""
			rafTMServer.updateTerm(message.M.Term)
			go rafTMServer.delayMessage(message)
			return
		}

		switch message.M.Type {
		case api.MessageType_APPEND_REPLY:
			rafTMServer.processAppendReply(message)

		case api.MessageType_GET_VALUE:
			rafTMServer.processGetValue(message)

		case api.MessageType_SET_VALUE:
			rafTMServer.processSetValue(message)
		}
	}

	emitHeartbeats := func() {
		for i, address := range rafTMServer.config.Servers {
			id := int32(i)
			if id != rafTMServer.id {
				rafTMServer.sendAppend(id, address)
			}
		}
		ticker.Reset(rafTMServer.config.Interval)
	}

	init := false
	for {
		exit := false
		rafTMServer.mutex.Lock()

		if !init {
			rafTMServer.resetNextIndices()
			rafTMServer.resetMatchedIndices()
			rafTMServer.log = append(rafTMServer.log, makeDefaultEntry())
			emitHeartbeats()
			init = true
		}

		select {
		case message := <-rafTMServer.transChannel:
			handleMessage(message)
		case message := <-rafTMServer.handle.C:
			handleMessage(message)
		case <-ticker.C:
			emitHeartbeats()
		}

		exit = rafTMServer.isShutdown || rafTMServer.currentRole != leaderRole
		rafTMServer.mutex.Unlock()

		if exit {
			ticker.Stop()
			return
		}
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) delayMessage(message *server.Message) {
	rafTMServer.transChannel <- message
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) updateTerm(term int32) {
	rafTMServer.currentTerm = term
	rafTMServer.currentVotes = 0
	rafTMServer.votedFor = nil
}

func (rafTMServer *RafTMServer) updateState() {
	for rafTMServer.commitIndex > rafTMServer.lastApplied {
		rafTMServer.lastApplied++

		entry := rafTMServer.log[rafTMServer.lastApplied]
		if len(entry.Key) == 0 {
			continue
		}

		rafTMServer.state[entry.Key] = entry.Value
		rafTMServer.debugPrintf("Committing {\"%v\" : %v}\n", entry.Key, entry.Value)
	}
}

func (rafTMServer *RafTMServer) updateCommitIndex() {
	for i := int32(len(rafTMServer.log)) - 1; i > rafTMServer.commitIndex; i-- {
		entry := rafTMServer.log[i]
		var count int32

		for j, matchedIndex := range rafTMServer.matchedIndices {
			id := int32(j)
			if id == rafTMServer.id || matchedIndex >= i {
				count++
			}
		}

		if count >= rafTMServer.config.Quorum && entry.Term == rafTMServer.currentTerm {
			rafTMServer.commitIndex = i
			break
		}
	}
}

func (rafTMServer *RafTMServer) resetNextIndices() {
	nextIndex := int32(len(rafTMServer.log))
	for i := range rafTMServer.nextIndices {
		rafTMServer.nextIndices[i] = nextIndex
	}
}

func (rafTMServer *RafTMServer) resetMatchedIndices() {
	for i := range rafTMServer.matchedIndices {
		rafTMServer.matchedIndices[i] = 0
	}
}

/* ==================================================================================================== */

func makeDefaultEntry() *api.LogEntry {
	defaultEntry := api.LogEntry{}
	defaultEntry.Term = 0
	defaultEntry.Key = ""
	defaultEntry.Value = []byte("0")
	return &defaultEntry
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) debugPrintf(format string, values ...any) {
	if !debugMode {
		return
	}

	var message string
	if len(values) == 0 {
		message = fmt.Sprint(format)
	} else {
		message = fmt.Sprintf(format, values...)
	}

	role := roleToString(rafTMServer.currentRole)
	header := fmt.Sprintf("[%v %v, Term %v] ", role, rafTMServer.id, rafTMServer.currentTerm)
	fmt.Print(header + message)
}

func roleToString(role int32) string {
	switch role {
	case followerRole:
		return "Follower"
	case candidateRole:
		return "Candidate"
	case leaderRole:
		return "Leader"
	}
	return "Unknown"
}

/* ==================================================================================================== */
