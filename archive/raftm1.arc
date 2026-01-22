/*
Copyright 2021 Ethan Blanton <eblanton@buffalo.edu>

This file is part of a CSE 486/586 project from the University at
Buffalo.  Distribution of this file or its associated repository
requiresponse the written permission of Ethan Blanton.  Sharing this file
may be a violation of academic integrity, please consult the course
policies for more information.
*/

package impl

import (
	"errors"
	"net"
	"time"

	"cse586.raftm/api"
	"cse586.raftm/given/server"
)

const (
	followerRole  = 0
	candidateRole = 1
	leaderRole    = 2
)

type RafTMServer struct {
	id          int32
	address     *net.UDPAddr
	role        int32
	currentTerm int32
	votedFor    *int32
	log         []*api.LogEntry
	state       map[string][]byte
	commitIndex int32
	lastApplied int32
	nextIndex   []int32
	matchIndex  []int32
	config      *api.ClusterConfig
	handle      *server.Handle
}

/*
==============================
| RafTMServer Implementation |
==============================
*/

func NewRafTMServer(n int, config *api.ClusterConfig) (*RafTMServer, error) {
	if n < 0 || n >= len(config.Servers) {
		return nil, errors.New("server n was not in config")
	}

	handle, err := server.New(config.Servers[n])
	if err != nil {
		return nil, err
	}

	rafTMServer := new(RafTMServer)
	rafTMServer.id = int32(n)
	rafTMServer.address = config.Servers[n]
	rafTMServer.role = followerRole
	rafTMServer.currentTerm = 0
	rafTMServer.votedFor = nil
	rafTMServer.log = make([]*api.LogEntry, 0)
	rafTMServer.state = make(map[string][]byte)
	rafTMServer.commitIndex = 0
	rafTMServer.lastApplied = 0
	rafTMServer.nextIndex = make([]int32, len(config.Servers))
	rafTMServer.matchIndex = make([]int32, len(config.Servers))
	rafTMServer.config = config
	rafTMServer.handle = handle

	go func() {
		for {
			switch rafTMServer.role {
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
	return -1, errors.New("not implemented")
}

func (rafTMServer *RafTMServer) GetEntry(n int) (entry *api.LogEntry, term int32, err error) {
	return nil, -1, errors.New("not implemented")
}

func (rafTMServer *RafTMServer) GetValue(key string) ([]byte, error) {
	return nil, errors.New("not implemented")
}

/*
==========================================
| APPEND / APPEND_REPLY Message Handlers |
==========================================
*/

func (rafTMServer *RafTMServer) sendAppend(id int32, address net.Addr) {
	length := int32(len(rafTMServer.log))
	index := rafTMServer.nextIndex[id]

	message := api.RafTMMessage{}
	message.Type = api.MessageType_APPEND
	message.Sender = rafTMServer.id
	message.Term = rafTMServer.currentTerm
	message.PrevIndex = index
	message.PrevTerm = rafTMServer.log[index].Term
	message.Entries = make([]*api.LogEntry, 0)
	message.Committed = rafTMServer.commitIndex
	for i := index; i < length; i++ {
		message.Entries = append(message.Entries, rafTMServer.log[i])
	}

	rafTMServer.handle.Send(&message, address)
}

func (rafTMServer *RafTMServer) processAppend(message *server.Message) {
	length := int32(len(rafTMServer.log))
	index := length - 1

	reply := api.RafTMMessage{}
	reply.Type = api.MessageType_APPEND_REPLY
	reply.Sender = rafTMServer.id
	reply.Term = rafTMServer.currentTerm
	reply.PrevIndex = 0
	reply.PrevTerm = 0
	if length > 0 {
		reply.PrevIndex = index
		reply.PrevTerm = rafTMServer.log[index].Term
	}

	defer rafTMServer.handle.Send(&reply, rafTMServer.address)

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

	if message.M.PrevIndex < int32(len(rafTMServer.log)) {
		rafTMServer.log = rafTMServer.log[:message.M.PrevIndex+1]
	}

	for _, entry := range reply.Entries {
		rafTMServer.log = append(rafTMServer.log, entry)
		length++
	}

	if message.M.Committed < rafTMServer.commitIndex {
		if message.M.Committed < index {
			rafTMServer.commitIndex = message.M.Committed
		} else {
			rafTMServer.commitIndex = index
		}
	}

	reply.Success = true
}

func (rafTMServer *RafTMServer) processAppendReply(message *server.Message) {
	if !message.M.Success {
		index := rafTMServer.nextIndex[message.M.Sender] - 1
		rafTMServer.nextIndex[message.M.Sender] = index
		rafTMServer.sendAppend(message.M.Sender, message.A)
		return
	}

	index := rafTMServer.nextIndex[message.M.Sender] + 1
	rafTMServer.nextIndex[message.M.Sender] = index
	rafTMServer.matchIndex[message.M.Sender] = index
}

/*
==============================================
| VOTE_REQUEST / VOTE_REPLY Message Handlers |
==============================================
*/

func (rafTMServer *RafTMServer) sendVoteRequest(id int32, address net.Addr) {
	length := rafTMServer.nextIndex[id]
	index := length - 1

	message := api.RafTMMessage{}
	message.Type = api.MessageType_VOTE_REPLY
	message.Sender = rafTMServer.id
	message.Term = rafTMServer.currentTerm
	message.PrevIndex = 0
	message.PrevTerm = 0
	if length > 0 {
		message.PrevIndex = index
		message.PrevTerm = rafTMServer.log[index].Term
	}

	rafTMServer.handle.Send(&message, address)
}

func (rafTMServer *RafTMServer) processVoteRequest(message *server.Message) {
	reply := api.RafTMMessage{}
	reply.Type = api.MessageType_VOTE_REPLY
	reply.Sender = rafTMServer.id
	reply.Term = rafTMServer.currentTerm

	defer rafTMServer.handle.Send(&reply, rafTMServer.address)

	if message.M.Term < rafTMServer.currentTerm {
		reply.Success = false
		return
	}

	if rafTMServer.votedFor != nil && message.M.Sender != *rafTMServer.votedFor {
		reply.Success = false
		return
	}

	length := int32(len(rafTMServer.log))
	index := length - 1

	var term int32
	if length != 0 {
		term = rafTMServer.log[index].Term
	}

	if message.M.PrevIndex >= length || message.M.PrevTerm > term {
		reply.Success = false
		return
	}

	reply.Success = true
}

/*
=====================================================
| GET_VALUE / SET_VALUE / REDIRECT Message Handlers |
=====================================================
*/

func (rafTMServer *RafTMServer) processGetValue(message *server.Message) {}

func (rafTMServer *RafTMServer) processSetValue(message *server.Message) {}

func (rafTMServer *RafTMServer) sendRedirect(address net.Addr) {}

/*
=======================
| Follower Procedures |
=======================
*/

func (rafTMServer *RafTMServer) followerProcedure() {
	defer recover()

	ticker := time.NewTicker(rafTMServer.config.Timeout())

	for {
		select {
		case message := <-rafTMServer.handle.C:
			rafTMServer.updateState()

			if message.M.Term > rafTMServer.currentTerm {
				rafTMServer.currentTerm = message.M.Term
				rafTMServer.votedFor = nil
			}

			switch message.M.Type {
			case api.MessageType_APPEND:
				rafTMServer.processAppend(message)
				ticker.Reset(rafTMServer.config.Timeout())

			case api.MessageType_VOTE_REQUEST:
				rafTMServer.processVoteRequest(message)
				ticker.Reset(rafTMServer.config.Timeout())

			case api.MessageType_GET_VALUE:
			case api.MessageType_SET_VALUE:
				rafTMServer.sendRedirect(message.A)
			}

		case <-ticker.C:
			ticker.Stop()
			rafTMServer.role = candidateRole
			return
		}
	}
}

func (rafTMServer *RafTMServer) transFollowerProcedure(message *server.Message) {
	rafTMServer.updateState()

	if message.M.Term > rafTMServer.currentTerm {
		rafTMServer.currentTerm = message.M.Term
		rafTMServer.votedFor = nil
	}

	switch message.M.Type {
	case api.MessageType_APPEND:
		rafTMServer.processAppend(message)

	case api.MessageType_VOTE_REQUEST:
		rafTMServer.processVoteRequest(message)

	case api.MessageType_GET_VALUE:
	case api.MessageType_SET_VALUE:
		rafTMServer.sendRedirect(message.A)
	}
}

/*
========================
| Candidate Procedures |
========================
*/

func (rafTMServer *RafTMServer) candidateProcedure() {
	defer recover()

	ticker := time.NewTicker(0)
	currentVotes := 0

	beginElection := func() {
		ticker.Reset(rafTMServer.config.Timeout())
		for i, address := range rafTMServer.config.Servers {
			id := int32(i)
			if id != rafTMServer.id {
				rafTMServer.sendVoteRequest(id, address)
			}
		}
		rafTMServer.currentTerm++
		rafTMServer.votedFor = &rafTMServer.id
		currentVotes = 1
	}

	clientMessages := make([]*server.Message, 0)

	beginElection()
	for {
		select {
		case message := <-rafTMServer.handle.C:
			rafTMServer.updateState()

			if message.M.Term >= rafTMServer.currentTerm {
				ticker.Stop()
				rafTMServer.role = followerRole
				rafTMServer.currentTerm = message.M.Term
				rafTMServer.votedFor = nil
				rafTMServer.transFollowerProcedure(message)
				for _, message := range clientMessages {
					rafTMServer.transFollowerProcedure(message)
				}
				return
			}

			switch message.M.Type {
			case api.MessageType_VOTE_REPLY:
				if message.M.Success {
					currentVotes++
				}
				if currentVotes >= rafTMServer.calculateMajority() {
					ticker.Stop()

					entry := api.LogEntry{}
					entry.Term = rafTMServer.currentTerm
					entry.Key = ""
					entry.Value = []byte{}

					rafTMServer.role = leaderRole
					rafTMServer.log = append(rafTMServer.log, &entry)
					for _, message := range clientMessages {
						rafTMServer.transLeaderProcedure(message)
					}
					return
				}

			case api.MessageType_GET_VALUE:
			case api.MessageType_SET_VALUE:
				clientMessages = append(clientMessages, message)
			}

		case <-ticker.C:
			beginElection()
		}
	}
}

/*
=====================
| Leader Procedures |
=====================
*/

func (rafTMServer *RafTMServer) leaderProcedure() {
	defer recover()

	for i := 0; i < len(rafTMServer.config.Servers); i++ {
		rafTMServer.nextIndex[i] = int32(len(rafTMServer.log))
		rafTMServer.matchIndex[i] = 0
	}

	go func() {
		for {
			if rafTMServer.role != leaderRole {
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

	for message := range rafTMServer.handle.C {
		rafTMServer.updateState()

		if message.M.Term > rafTMServer.currentTerm {
			rafTMServer.role = followerRole
			rafTMServer.currentTerm = message.M.Term
			rafTMServer.votedFor = nil
			rafTMServer.transFollowerProcedure(message)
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

		rafTMServer.updateCommitIndex()
	}
}

func (rafTMServer *RafTMServer) transLeaderProcedure(message *server.Message) {
	rafTMServer.updateState()

	if message.M.Term > rafTMServer.currentTerm {
		rafTMServer.role = followerRole
		rafTMServer.currentTerm = message.M.Term
		rafTMServer.votedFor = nil
		rafTMServer.transFollowerProcedure(message)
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

	rafTMServer.updateCommitIndex()
}

/*
==================
| Server Updates |
==================
*/

func (rafTMServer *RafTMServer) updateState() {
	for rafTMServer.commitIndex > rafTMServer.lastApplied {
		rafTMServer.lastApplied++
		// apply log[lastApplied] to state machine
	}
}

func (rafTMServer *RafTMServer) updateCommitIndex() {
	length := int32(len(rafTMServer.log))

	for i := length - 1; i > rafTMServer.currentTerm; i-- {
		count := 0
		for _, index := range rafTMServer.matchIndex {
			if index > i {
				count++
			}
		}

		term := rafTMServer.log[i].Term

		if count > rafTMServer.calculateMajority() && term == rafTMServer.currentTerm {
			rafTMServer.commitIndex = i
			break
		}
	}
}

/*
=========================
| Miscellaneous Methods |
=========================
*/

func (rafTMServer *RafTMServer) calculateMajority() int {
	return len(rafTMServer.config.Servers)/2 + 1
}
