/*
Copyright 2021 Ethan Blanton <eblanton@buffalo.edu>

This file is part of a CSE 486/586 project from the University at
Buffalo.  Distribution of this file or its associated repository
requires the written permission of Ethan Blanton.  Sharing this file
may be a violation of academic integrity, please consult the course
policies for more information.
*/

package tests

import (
	"testing"

	"cse586.raftm/api"
	"cse586.raftm/impl"
)

// Note that we cannot even test if we can connect to the server here
// without requiring other functionality, so we'll just make sure it
// didn't return an error or a nil server.  First things first, right?
func TestNewServer(t *testing.T) {
	// t.FailNow() // disable this test

	cfg, err := api.ParseClusterConfigJSON([]byte(`{"Interval":"100ms","MinTimeout":"250ms","MaxTimeout":"500ms","Quorum":2,"Servers":["localhost:1700","localhost:6600"]}`))
	if err != nil {
		t.Fatalf("Bad config: %v", err)
	}

	s, err := impl.NewRafTMServer(0, &cfg)
	if err != nil || s == nil {
		t.Errorf("Could not create server: %v", s)
	}
}
