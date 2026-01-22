/*
Questions for Office Hours?
1) I am processing each message one at a time. I don't think this is correct. (it is)
2) When will GET_VALUE / SET_VALUE wait for a commit? (Only SET_VALUE will wait until the value commits)
3) When will GET_VALUE / SET_VALUE fail? (When they are 'badly formed', or when GET_VALUE's key couldn't be found)
*/

/* ==================================================================================================== */

package impl

import (
	"errors"
	"fmt"
	"net"
	"time"

	"cse586.raftm/api"
	"cse586.raftm/given/server"
)

/* ==================================================================================================== */

const (
	followerRole  = 0
	candidateRole = 1
	leaderRole    = 2

	debugMode = true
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
}

/* ==================================================================================================== */

func NewRafTMServer(id int, config *api.ClusterConfig) (*RafTMServer, error) {
	if id < 0 || id >= len(config.Servers) {
		return nil, errors.New("id was not in config")
	}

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

	go func() {
		for {
			switch rafTMServer.currentRole {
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
	return rafTMServer.handle.Close()
}

func (rafTMServer *RafTMServer) Committed() (int, error) {
	return int(rafTMServer.commitIndex), nil
}

func (rafTMServer *RafTMServer) GetEntry(n int) (entry *api.LogEntry, term int32, err error) {
	index := int32(n)
	if index > rafTMServer.commitIndex {
		return nil, 0, errors.New("nth committed entry not found")
	}

	entry = rafTMServer.log[index]
	return entry, entry.Term, nil
}

func (rafTMServer *RafTMServer) GetValue(key string) ([]byte, error) {
	value, ok := rafTMServer.state[key]
	if !ok {
		return nil, errors.New("key not found")
	}

	return value, nil
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) sendAppend(id int32, address net.Addr) {
	length := int32(len(rafTMServer.log))
	prevIndex := rafTMServer.nextIndices[id] - 1

	message := api.RafTMMessage{}
	message.Type = api.MessageType_APPEND
	message.Sender = rafTMServer.id
	message.Term = rafTMServer.currentTerm
	message.PrevIndex = prevIndex
	message.PrevTerm = 0
	message.Entries = append(make([]*api.LogEntry, 0, 1), makeDefaultEntry())
	for i := prevIndex + 1; i < length; i++ {
		message.Entries = append(message.Entries, rafTMServer.log[i])
	}
	message.Entries = message.Entries[1:]
	message.Committed = rafTMServer.commitIndex

	rafTMServer.handle.Send(&message, address)
}

func (rafTMServer *RafTMServer) processAppend(message *server.Message) {
	// rafTMServer.debugPrintf("Sending APPEND_REPLY to %v\n", message.M.Sender)

	length := int32(len(rafTMServer.log))
	lastIndex := length - 1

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

	if message.M.PrevIndex > length {
		reply.Success = false
		return
	}

	if message.M.PrevTerm != rafTMServer.log[message.M.PrevIndex].Term {
		reply.Success = false
		return
	}

	if message.M.PrevIndex < length {
		rafTMServer.log = rafTMServer.log[:message.M.PrevIndex+1]
	}

	fmt.Printf("Debug6: %v, length %v\n", message.M.Entries, length)
	for _, entry := range message.M.Entries {
		rafTMServer.log = append(rafTMServer.log, entry)
		lastIndex++
	}

	if message.M.Committed < rafTMServer.commitIndex {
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
	// rafTMServer.debugPrintf("Recieved APPEND_REPLY from %v\n", message.M.Sender)

	if !message.M.Success {
		rafTMServer.nextIndices[message.M.Sender]--
		rafTMServer.sendAppend(message.M.Sender, message.A)
		return
	}

	rafTMServer.nextIndices[message.M.Sender] = message.M.PrevIndex + 1
	rafTMServer.matchedIndices[message.M.Sender] = message.M.PrevIndex
	// fmt.Printf("Debug1: %v\n", rafTMServer.matchedIndices[message.M.Sender])
	rafTMServer.updateCommitIndex()
	rafTMServer.updateState()
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) sendVoteRequest(address net.Addr) {
	length := int32(len(rafTMServer.log))
	lastIndex := length - 1

	message := api.RafTMMessage{}
	message.Type = api.MessageType_VOTE_REQUEST
	message.Sender = rafTMServer.id
	message.Term = rafTMServer.currentTerm
	message.PrevIndex = lastIndex
	message.PrevTerm = rafTMServer.log[lastIndex].Term

	rafTMServer.handle.Send(&message, address)
}

func (rafTMServer *RafTMServer) processVoteRequest(message *server.Message) {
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

	length := int32(len(rafTMServer.log))
	lastIndex := length - 1
	lastTerm := rafTMServer.log[lastIndex].Term

	if message.M.PrevIndex < lastIndex || message.M.PrevTerm < lastTerm {
		reply.Success = false
		return
	}

	reply.Success = true
}

func (rafTMServer *RafTMServer) processVoteReply(message *server.Message) {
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
	reply.Type = api.MessageType_REDIRECT
	reply.Sequence = message.M.Sequence
	reply.Entries = make([]*api.LogEntry, 0)

	go func() {
		defer rafTMServer.handle.Send(&reply, message.A)

		value, ok := rafTMServer.state[entry.Key]
		if !ok {
			reply.Success = false
			return
		}

		entry.Value = value
		reply.Success = true
		reply.Entries = append(reply.Entries, entry)
	}()
}

func (rafTMServer *RafTMServer) processSetValue(message *server.Message) {
	rafTMServer.debugPrintf("Acknowledging SET_VALUE for sequence %v\n", message.M.Sequence)

	entry := &api.LogEntry{}
	entry.Term = rafTMServer.currentTerm
	entry.Key = message.M.Entries[0].Key
	entry.Value = message.M.Entries[0].Value
	rafTMServer.log = append(rafTMServer.log, entry)

	reply := api.RafTMMessage{}
	reply.Type = api.MessageType_REDIRECT
	reply.Sequence = message.M.Sequence
	reply.Entries = make([]*api.LogEntry, 0)

	go func() {
		defer rafTMServer.handle.Send(&reply, message.A)

		for {
			_, ok := rafTMServer.state[entry.Key]
			if ok {
				break
			}
		}

		reply.Success = true
		reply.Entries = append(reply.Entries, entry)
	}()
}

func (rafTMServer *RafTMServer) sendRedirect(address net.Addr, sequence int32) {
	rafTMServer.debugPrintf("Sending REDIRECT for sequence %v\n", sequence)

	go func() {
		for {
			if rafTMServer.currentLeader != "" {
				break
			}
		}

		reply := api.RafTMMessage{}
		reply.Type = api.MessageType_REDIRECT
		reply.Sequence = sequence
		reply.Leader = rafTMServer.currentLeader
		rafTMServer.handle.Send(&reply, address)
	}()
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) followerProcedure() {
	defer recover()

	rafTMServer.debugPrintf("\nStarting follower procedure\n")

	ticker := time.NewTicker(rafTMServer.config.Timeout())

	handleMessage := func(message *server.Message) {
		if message.M.Term > rafTMServer.currentTerm {
			rafTMServer.currentLeader = message.A.String()
			rafTMServer.updateTerm(message.M.Term)
		}

		switch message.M.Type {
		case api.MessageType_APPEND:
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
		select {
		case message := <-rafTMServer.transChannel:
			handleMessage(message)
		case message := <-rafTMServer.handle.C:
			handleMessage(message)
		case <-ticker.C:
			ticker.Stop()
			rafTMServer.currentRole = candidateRole
			rafTMServer.currentLeader = ""
		}

		if rafTMServer.currentRole != followerRole {
			return
		}
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) candidateProcedure() {
	defer recover()

	rafTMServer.debugPrintf("\nStarting candidate procedure\n")

	ticker := time.NewTicker(time.Second)

	beginElection := func() {
		rafTMServer.updateTerm(rafTMServer.currentTerm + 1)
		rafTMServer.currentVotes++
		rafTMServer.votedFor = &rafTMServer.id

		for i, address := range rafTMServer.config.Servers {
			id := int32(i)
			if id != rafTMServer.id {
				rafTMServer.sendVoteRequest(address)
			}
		}

		ticker.Reset(rafTMServer.config.Timeout())
	}

	handleMessage := func(message *server.Message) {
		if message.M.Term > rafTMServer.currentTerm {
			ticker.Stop()
			rafTMServer.currentRole = followerRole
			rafTMServer.currentLeader = message.A.String()
			rafTMServer.updateTerm(message.M.Term)
			rafTMServer.transChannel <- message
			return
		}

		switch message.M.Type {
		case api.MessageType_APPEND:
			if message.M.Term >= rafTMServer.currentTerm {
				ticker.Stop()
				rafTMServer.currentRole = followerRole
				rafTMServer.currentLeader = message.A.String()
				rafTMServer.updateTerm(message.M.Term)
				rafTMServer.transChannel <- message
				return
			}

		case api.MessageType_VOTE_REPLY:
			rafTMServer.processVoteReply(message)
			if rafTMServer.currentVotes >= rafTMServer.config.Quorum {
				ticker.Stop()
				rafTMServer.currentRole = leaderRole
				rafTMServer.currentLeader = rafTMServer.address.String()
				return
			}

		case api.MessageType_GET_VALUE, api.MessageType_SET_VALUE:
			rafTMServer.transChannel <- message
		}
	}

	beginElection()
	for {
		select {
		case message := <-rafTMServer.handle.C:
			handleMessage(message)
		case <-ticker.C:
			beginElection()
		}

		if rafTMServer.currentRole != candidateRole {
			return
		}
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) leaderProcedure() {
	defer recover()

	rafTMServer.debugPrintf("\nStarting leader procedure\n")

	rafTMServer.resetNextIndices()
	rafTMServer.resetMatchedIndices()

	go func() {
		for {
			if rafTMServer.currentRole != leaderRole {
				return
			}

			for i, address := range rafTMServer.config.Servers {
				id := int32(i)
				if id != rafTMServer.id {
					rafTMServer.sendAppend(id, address)
				}
			}

			time.Sleep(rafTMServer.config.Interval)
		}
	}()

	handleMessage := func(message *server.Message) {
		if message.M.Term > rafTMServer.currentTerm {
			rafTMServer.currentRole = followerRole
			rafTMServer.currentLeader = message.A.String()
			rafTMServer.updateTerm(message.M.Term)
			rafTMServer.transChannel <- message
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

	for {
		select {
		case message := <-rafTMServer.transChannel:
			handleMessage(message)
		case message := <-rafTMServer.handle.C:
			handleMessage(message)
		}

		if rafTMServer.currentRole != leaderRole {
			return
		}
	}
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
		rafTMServer.state[entry.Key] = entry.Value
		rafTMServer.debugPrintf("Committing %v\n", entry.Key)
	}
}

func (rafTMServer *RafTMServer) updateCommitIndex() {
	// fmt.Printf("Debug2: %v\n", rafTMServer.log[rafTMServer.commitIndex+1:])
	for i, entry := range rafTMServer.log[rafTMServer.commitIndex+1:] {
		n := int32(i)
		var count int32

		for i, matchedIndex := range rafTMServer.matchedIndices {
			id := int32(i)
			if id == rafTMServer.id || matchedIndex >= n {
				count++
			}
		}

		if count >= rafTMServer.config.Quorum && entry.Term == rafTMServer.currentTerm {
			rafTMServer.commitIndex = n
		}
	}

	rafTMServer.debugPrintf("Updated commitIndex to %v\n", rafTMServer.commitIndex)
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
	defaultEntry.Key = "default"
	defaultEntry.Value = []byte("")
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
	header := fmt.Sprintf("[Server %v (%v), Term %v] ", rafTMServer.id, role, rafTMServer.currentTerm)
	if len(message) != 0 && message[0] == '\n' {
		header = "\n" + header
		message = message[1:]
	}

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
