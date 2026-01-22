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
	id           int32
	address      *net.UDPAddr
	currentRole  int32
	currentTerm  int32
	currentVotes int32
	votedFor     *int32
	config       *api.ClusterConfig
	handle       *server.Handle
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
	rafTMServer.currentRole = followerRole
	rafTMServer.currentTerm = 0
	rafTMServer.votedFor = nil
	rafTMServer.config = config
	rafTMServer.handle = handle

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
	return -1, errors.New("not implemented")
}

func (rafTMServer *RafTMServer) GetEntry(n int) (entry *api.LogEntry, term int32, err error) {
	return nil, -1, errors.New("not implemented")
}

func (rafTMServer *RafTMServer) GetValue(key string) ([]byte, error) {
	return nil, errors.New("not implemented")
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) sendAppend(id int32, address net.Addr) {
	// rafTMServer.debugPrintf("Sending APPEND to %v\n", id)

	message := api.RafTMMessage{}
	message.Type = api.MessageType_APPEND
	message.Sender = rafTMServer.id
	message.Term = rafTMServer.currentTerm
	rafTMServer.handle.Send(&message, address)
}

func (rafTMServer *RafTMServer) processAppend(message *server.Message) {
	// rafTMServer.debugPrintf("Recieved APPEND from %v\n", message.M.Sender)

	reply := api.RafTMMessage{}
	reply.Type = api.MessageType_VOTE_REQUEST
	reply.Sender = rafTMServer.id
	reply.Term = rafTMServer.currentTerm
	reply.Success = true
	rafTMServer.handle.Send(&reply, message.A)
}

func (rafTMServer *RafTMServer) processAppendReply(message *server.Message) {
	// rafTMServer.debugPrintf("Recieved APPEND_REPLY from %v\n", message.M.Sender)
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) sendVoteRequest(id int32, address net.Addr) {
	rafTMServer.debugPrintf("Sending VOTE_REQUEST to %v\n", id)

	message := api.RafTMMessage{}
	message.Type = api.MessageType_VOTE_REQUEST
	message.Sender = rafTMServer.id
	message.Term = rafTMServer.currentTerm
	rafTMServer.handle.Send(&message, address)
}

func (rafTMServer *RafTMServer) processVoteRequest(message *server.Message) {
	rafTMServer.debugPrintf("Sending VOTE_REPLY to %v\n", message.M.Sender)

	reply := api.RafTMMessage{}
	reply.Type = api.MessageType_VOTE_REPLY
	reply.Sender = rafTMServer.id
	reply.Term = rafTMServer.currentTerm

	if message.M.Term < rafTMServer.currentTerm {
		reply.Success = false
		rafTMServer.handle.Send(&reply, message.A)
		return
	}

	if rafTMServer.votedFor != nil && message.M.Sender != *rafTMServer.votedFor {
		reply.Success = false
		rafTMServer.handle.Send(&reply, message.A)
		return
	}

	reply.Success = true
	rafTMServer.handle.Send(&reply, message.A)
}

func (rafTMServer *RafTMServer) processVoteReply(message *server.Message) {
	rafTMServer.debugPrintf("Recieved VOTE_REPLY from %v\n", message.M.Sender)

	if message.M.Success {
		rafTMServer.currentVotes++
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) followerProcedure() {
	defer recover()

	rafTMServer.debugPrintf("\nStarting follower procedure\n")

	ticker := time.NewTicker(rafTMServer.config.Timeout())

	for {
		select {
		case message := <-rafTMServer.handle.C:
			if message.M.Term > rafTMServer.currentTerm {
				rafTMServer.updateTerm(message.M.Term)
				rafTMServer.debugPrintf("Updating term\n")
			}

			switch message.M.Type {
			case api.MessageType_APPEND:
				rafTMServer.processAppend(message)
				ticker.Reset(rafTMServer.config.Timeout())

			case api.MessageType_VOTE_REQUEST:
				rafTMServer.processVoteRequest(message)
				ticker.Reset(rafTMServer.config.Timeout())
			}

		case <-ticker.C:
			ticker.Stop()
			rafTMServer.currentRole = candidateRole
			return
		}
	}
}

func (rafTMServer *RafTMServer) proceedAsFollower(message *server.Message) {
	if message.M.Term > rafTMServer.currentTerm {
		rafTMServer.updateTerm(message.M.Term)
	}

	switch message.M.Type {
	case api.MessageType_APPEND:
		rafTMServer.processAppend(message)

	case api.MessageType_VOTE_REQUEST:
		rafTMServer.processVoteRequest(message)
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) candidateProcedure() {
	defer recover()

	rafTMServer.debugPrintf("\nStarting candidate procedure\n")

	ticker := time.NewTicker(1 * time.Second)

	beginElection := func() {
		rafTMServer.updateTerm(rafTMServer.currentTerm + 1)
		rafTMServer.currentVotes++
		rafTMServer.votedFor = &rafTMServer.id
		rafTMServer.debugPrintf("Holding election, incrementing term\n")

		for i, address := range rafTMServer.config.Servers {
			id := int32(i)
			if id != rafTMServer.id {
				rafTMServer.sendVoteRequest(id, address)
			}
		}

		ticker.Reset(rafTMServer.config.Timeout())
	}

	beginElection()
	for {
		select {
		case message := <-rafTMServer.handle.C:
			if message.M.Term > rafTMServer.currentTerm {
				ticker.Stop()
				rafTMServer.currentRole = followerRole
				rafTMServer.updateTerm(message.M.Term)
				rafTMServer.proceedAsFollower(message)
				rafTMServer.debugPrintf("A higher term was found, converting to follower\n")
				return
			}

			switch message.M.Type {
			case api.MessageType_APPEND:
				ticker.Stop()
				rafTMServer.currentRole = followerRole
				rafTMServer.updateTerm(message.M.Term)
				rafTMServer.proceedAsFollower(message)
				rafTMServer.debugPrintf("A new leader was found, converting to follower\n")

			case api.MessageType_VOTE_REPLY:
				rafTMServer.processVoteReply(message)
				if rafTMServer.currentVotes >= rafTMServer.config.Quorum {
					ticker.Stop()
					rafTMServer.currentRole = leaderRole
					rafTMServer.debugPrintf("Election won, converting to leader\n")
					return
				}
			}

		case <-ticker.C:
			rafTMServer.debugPrintf("Election timed out, retrying election\n")
			beginElection()
		}
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) leaderProcedure() {
	defer recover()

	rafTMServer.debugPrintf("\nStarting leader procedure\n")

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

	for message := range rafTMServer.handle.C {
		if message.M.Term > rafTMServer.currentTerm {
			rafTMServer.currentRole = followerRole
			rafTMServer.updateTerm(message.M.Term)
			rafTMServer.proceedAsFollower(message)
			rafTMServer.debugPrintf("A new leader was found, converting to follower\n")
			return
		}

		switch message.M.Type {
		case api.MessageType_APPEND_REPLY:
			rafTMServer.processAppendReply(message)
		}
	}
}

/* ==================================================================================================== */

func (rafTMServer *RafTMServer) updateTerm(term int32) {
	rafTMServer.currentTerm = term
	rafTMServer.currentVotes = 0
	rafTMServer.votedFor = nil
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
