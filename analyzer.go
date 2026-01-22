/* ==================================================================================================== */

package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"cse586.raftm/api"
	"cse586.raftm/given/client"
	"cse586.raftm/impl"
)

/* ==================================================================================================== */

func main() {
	defer time.Sleep(120 * time.Second)

	if len(os.Args) != 3 {
		fmt.Fprintf(os.Stderr, "%v\n", fmt.Errorf("not enough arguments provided"))
		return
	}

	id, e := strconv.Atoi(os.Args[1])
	if e != nil {
		fmt.Fprintf(os.Stderr, "%v\n", e)
		return
	}

	isClientHandler := os.Args[2] == "true"

	interval := "\"Interval\":\"1000ms\""
	minTimeout := "\"MinTimeout\":\"2500ms\""
	maxTimeout := "\"MaxTimeout\":\"5000ms\""
	quorum := "\"Quorum\":3"
	servers := "\"Servers\":[\"localhost:3000\",\"localhost:5000\",\"localhost:8000\",\"localhost:8080\"]"
	json := fmt.Sprintf("{%v,%v,%v,%v,%v}", interval, minTimeout, maxTimeout, quorum, servers)
	config, e := api.ParseClusterConfigJSON([]byte(json))
	if e != nil {
		fmt.Fprintf(os.Stderr, "%v\n", e)
		return
	}

	rafTMServer, e := impl.NewRafTMServer(id, &config)
	if e != nil {
		fmt.Fprintf(os.Stderr, "%v\n", e)
		return
	}
	defer rafTMServer.Shutdown()

	time.Sleep(config.MaxTimeout + config.Interval)

	if isClientHandler {
		fmt.Printf("This is the client handler\n")
	}

	for {
		if isClientHandler {
			commitIndex, _ := rafTMServer.Committed()
			sequence := int32(commitIndex)
			key := fmt.Sprintf("key%v", commitIndex)
			value := fmt.Appendf(nil, "key%v", commitIndex)
			doSubmitRequest(config.Servers[id].String(), &sequence, key, value)
		}
	}
}

/* ==================================================================================================== */

func doSubmitRequest(address string, sequence *int32, key string, value []byte) {
	defer func() { recover() }()

	for {
		_, e := client.Request(address, sequence, api.MessageType_SET_VALUE, key, value)
		if e != nil {
			redirect, ok := e.(*client.RedirectError)
			if !ok {
				return
			}
			address = redirect.Address
			continue
		}
		return
	}
}

/* ==================================================================================================== */
