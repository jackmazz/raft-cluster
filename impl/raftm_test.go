/* ==================================================================================================== */

package impl

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"cse586.raftm/api"
	"cse586.raftm/given/client"
)

/* ==================================================================================================== */

const (
	address1 = "localhost:3000"
	address2 = "localhost:5000"
	address3 = "localhost:8000"
	address4 = "localhost:8080"
	address5 = "localhost:4586"
)

/* ==================================================================================================== */

func Test_Standard(testManager *testing.T) {
	serverCount := 4

	interval := "\"Interval\":\"150ms\""
	minTimeout := "\"MinTimeout\":\"200ms\""
	maxTimeout := "\"MaxTimeout\":\"400ms\""
	quorum := "\"Quorum\":3"
	servers := "\"Servers\":[\"" + address1 + "\",\"" + address2 + "\",\"" + address3 + "\",\"" + address4 + "\"]"
	json := fmt.Sprintf("{%v,%v,%v,%v,%v}", interval, minTimeout, maxTimeout, quorum, servers)
	config, e := api.ParseClusterConfigJSON([]byte(json))
	if e != nil {
		testManager.Fatalf("JSON parsing failed with error [%v]", e)
		return
	}

	keys := make([]string, 0, serverCount)
	values := make([][]byte, 0, serverCount)
	for i := 0; i < serverCount; i++ {
		keys = append(keys, fmt.Sprintf("key%v", i))
		values = append(values, fmt.Appendf(nil, "value%v", i))
	}

	channel := make(chan error)
	defer close(channel)

	iterCount := 3
	for i := 1; i <= iterCount; i++ {
		rafTMServers := make([]*RafTMServer, 0, serverCount)
		for j := 0; j < serverCount; j++ {
			rafTMServer, e := NewRafTMServer(j, &config)
			if e != nil {
				testManager.Fatalf("Server creation failed with error [%v]", e)
			}
			rafTMServers = append(rafTMServers, rafTMServer)
		}

		time.Sleep(3 * config.MaxTimeout)

		for j, rafTMServer := range rafTMServers {
			go doSubmitRequest(rafTMServer.address.String(), keys[j], values[j], channel, testManager)
		}

		for j := 0; j < serverCount-1; j++ {
			select {
			case e = <-channel:
				if e != nil {
					testManager.Fatalf("Request failed with error [%v]", e)
				}
			case <-time.After(2 * config.MaxTimeout):
				testManager.Fatalf("Request timed out")
			}
		}

		time.Sleep(time.Duration(serverCount)*config.Interval + config.Interval>>1)
		for j := 0; j < serverCount; j++ {
			for _, rafTMServer := range rafTMServers {
				verifyValue(rafTMServer, keys[j], values[j], testManager)
			}
		}

		for _, rafTMServer := range rafTMServers {
			rafTMServer.Shutdown()
		}

		testManager.Logf("Iteration %v complete", i)
	}

	testManager.Logf("Test complete")
}

/* ==================================================================================================== */

func Test_Commitment(testManager *testing.T) {
	serverCount := 5

	interval := "\"Interval\":\"150ms\""
	minTimeout := "\"MinTimeout\":\"200ms\""
	maxTimeout := "\"MaxTimeout\":\"400ms\""
	quorum := "\"Quorum\":3"
	servers := "\"Servers\":[\"" + address1 + "\",\"" + address2 + "\",\"" + address3 + "\",\"" + address4 + "\",\"" + address5 + "\"]"
	json := fmt.Sprintf("{%v,%v,%v,%v,%v}", interval, minTimeout, maxTimeout, quorum, servers)
	config, e := api.ParseClusterConfigJSON([]byte(json))
	if e != nil {
		testManager.Fatalf("JSON parsing failed with error [%v]", e)
		return
	}

	keys := make([]string, 0, serverCount)
	values := make([][]byte, 0, serverCount)
	for i := 0; i < serverCount; i++ {
		keys = append(keys, fmt.Sprintf("key%v", i))
		values = append(values, fmt.Appendf(nil, "value%v", i))
	}

	channel := make(chan error)
	defer close(channel)

	rafTMServers := make([]*RafTMServer, 0, serverCount)
	leader, e := NewRafTMServer(0, &config)
	if e != nil {
		testManager.Fatalf("Server creation failed with error [%v]", e)
	}
	rafTMServers = append(rafTMServers, leader)

	// server 0 will likely become leader
	time.Sleep(config.MaxTimeout + config.Interval)

	for i := 1; i < serverCount; i++ {
		rafTMServer, e := NewRafTMServer(i, &config)
		if e != nil {
			testManager.Fatalf("Server creation failed with error [%v]", e)
		}
		rafTMServers = append(rafTMServers, rafTMServer)
	}

	time.Sleep(3 * config.MaxTimeout)

	for i := 0; i < serverCount-1; i++ {
		go doSubmitRequest(leader.address.String(), keys[i], values[i], channel, testManager)
	}

	for i := 0; i < serverCount-2; i++ {
		select {
		case e = <-channel:
			if e != nil {
				testManager.Fatalf("Request failed with error [%v]", e)
			}
		case <-time.After(2 * config.MaxTimeout):
			testManager.Fatalf("Request timed out")
		}
	}

	// value4 should be lost
	go doSubmitRequest(leader.address.String(), keys[serverCount-1], values[serverCount-1], channel, testManager)
	leader.Shutdown()
	rafTMServers[serverCount-1].Shutdown()

	time.Sleep(time.Duration(serverCount)*config.Interval + config.Interval>>1)
	for i := 0; i < serverCount-1; i++ {
		for j := 1; j < serverCount-1; j++ {
			verifyValue(rafTMServers[j], keys[i], values[i], testManager)
		}
	}
	for i := 1; i < serverCount-1; i++ {
		verifyValueLoss(rafTMServers[i], keys[serverCount-1], testManager)
	}

	for i := 1; i < serverCount-1; i++ {
		rafTMServers[i].Shutdown()
	}

	testManager.Logf("Test complete")
}

/* ==================================================================================================== */

func Test_Shutdown(testManager *testing.T) {
	interval := "\"Interval\":\"150ms\""
	minTimeout := "\"MinTimeout\":\"200ms\""
	maxTimeout := "\"MaxTimeout\":\"400ms\""
	quorum := "\"Quorum\":3"
	servers := "\"Servers\":[\"" + address1 + "\",\"" + address2 + "\",\"" + address3 + "\",\"" + address4 + "\"]"
	json := fmt.Sprintf("{%v,%v,%v,%v,%v}", interval, minTimeout, maxTimeout, quorum, servers)
	config, e := api.ParseClusterConfigJSON([]byte(json))
	if e != nil {
		testManager.Fatalf("JSON parsing failed with error [%v]", e)
		return
	}

	rafTMServer, e := NewRafTMServer(0, &config)
	if e != nil {
		testManager.Fatalf("Server creation failed with error [%v]", e)
	}

	time.Sleep(config.MaxTimeout + config.Interval)

	e = rafTMServer.Shutdown()
	if e != nil {
		testManager.Logf("Server shutdown failed")
	}

	e = rafTMServer.Shutdown()
	if e != nil {
		testManager.Logf("Server shutdown correctly failed")
	}

	testManager.Logf("Test complete")
}

/* ==================================================================================================== */

func doSubmitRequest(address string, key string, value []byte, channel chan error, testManager *testing.T) {
	defer func() { recover() }()

	var sequence int32
	for {
		testManager.Logf("Sending SET_VALUE {\"%v\" : %v}\n", key, value)
		message, e := client.Request(address, &sequence, api.MessageType_SET_VALUE, key, value)
		if e != nil {
			redirect, ok := e.(*client.RedirectError)
			if ok {
				testManager.Logf("REDIRECT recieved for SET_VALUE {\"%v\" : %v}\n", key, value)
				address = redirect.Address
				continue
			}

			channel <- e
			return
		}

		if message.Type != api.MessageType_ACK {
			channel <- fmt.Errorf("recieved incorrect message type: (expected %v), (actual %v)", api.MessageType_ACK, message.Type)
			return
		}

		if !message.Success {
			channel <- fmt.Errorf("recieved unsuccessful message: %v", message)
			return
		}

		testManager.Logf("ACK recieved for SET_VALUE {\"%v\" : %v}\n", key, value)
		channel <- nil
		return
	}
}

func verifyValue(rafTMServer api.RafTMServer, key string, value []byte, testManager *testing.T) {
	actualValue, e := rafTMServer.GetValue(key)
	if e != nil {
		testManager.Fatalf("Retrieval failed for \"%v\": %v", key, e)
	}

	if !bytes.Equal(value, actualValue) {
		testManager.Fatalf("Recieved incorrect value for \"%v\": (expected %v), (actual %v)", key, value, actualValue)
	}

	testManager.Logf("Recieved correct value for \"%v\": %v", key, actualValue)
}

func verifyValueLoss(rafTMServer api.RafTMServer, key string, testManager *testing.T) {
	value, e := rafTMServer.GetValue(key)
	if e == nil {
		testManager.Fatalf("Retrieval should have failed for \"%v\" (found %v)", key, value)
	}

	testManager.Logf("Retrieval correctly failed for \"%v\"", key)
}

/* ==================================================================================================== */
