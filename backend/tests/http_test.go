package tests

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"raft/httpapi"
	"raft/proto"
)

// TestPutHandlerCommitsWithoutPanic guards the path that previously panicked:
// POST /put dereferenced a nil NodeState and then read its own commit
// notification from the shared request channel.
func TestPutHandlerCommitsWithoutPanic(t *testing.T) {
	c := newTestCluster(t, 3)
	ts := httptest.NewServer(httpapi.NewServer(c.nodes[0].ns).Handler())
	defer ts.Close()

	client := &http.Client{}

	resp, err := client.Post(ts.URL+"/put", "application/json", strings.NewReader(`{"Key":"alpha","Val":"beta"}`))
	if err != nil {
		t.Fatalf("POST /put: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /put status = %d, want %d", resp.StatusCode, http.StatusCreated)
	}

	c.waitValue("alpha", "beta")

	getResp, err := client.Get(ts.URL + "/get?key=alpha")
	if err != nil {
		t.Fatalf("GET /get: %v", err)
	}
	body := struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}{}
	if err := json.NewDecoder(getResp.Body).Decode(&body); err != nil {
		t.Fatalf("decode GET /get: %v", err)
	}
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || body.Value != "beta" {
		t.Fatalf("GET /get status = %d, value = %q", getResp.StatusCode, body.Value)
	}

	delReq, err := http.NewRequest(http.MethodDelete, ts.URL+"/del?key=alpha", nil)
	if err != nil {
		t.Fatalf("build DELETE: %v", err)
	}
	delResp, err := client.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE /del: %v", err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /del status = %d, want %d", delResp.StatusCode, http.StatusOK)
	}

	c.waitAbsent("alpha")

	missingResp, err := client.Get(ts.URL + "/get?key=alpha")
	if err != nil {
		t.Fatalf("GET /get after delete: %v", err)
	}
	_ = missingResp.Body.Close()
	if missingResp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET /get after delete status = %d, want %d", missingResp.StatusCode, http.StatusNotFound)
	}
}

func TestStateHandlerExposesReplicationAndSnapshot(t *testing.T) {
	c := newTestCluster(t, 3)
	ts := httptest.NewServer(httpapi.NewServer(c.nodes[0].ns).Handler())
	defer ts.Close()

	c.mustApply(0, proto.Command_PUT, "alpha", "beta")
	c.waitCommitCaughtUp()

	resp, err := http.Get(ts.URL + "/state?limit=10")
	if err != nil {
		t.Fatalf("GET /state: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /state status = %d", resp.StatusCode)
	}

	var snapshot struct {
		Node struct {
			Role        string `json:"role"`
			CommitIndex uint64 `json:"commitIndex"`
			LastIndex   uint64 `json:"lastIndex"`
		} `json:"node"`
		Log []struct {
			Index     uint64 `json:"index"`
			Committed bool   `json:"committed"`
		} `json:"log"`
		Snapshot struct {
			LastIncludedIndex uint64 `json:"lastIncludedIndex"`
			LastIncludedTerm  uint64 `json:"lastIncludedTerm"`
		} `json:"snapshot"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&snapshot); err != nil {
		t.Fatalf("decode /state: %v", err)
	}
	if snapshot.Node.Role != "leader" {
		t.Fatalf("role = %q, want leader", snapshot.Node.Role)
	}
	if snapshot.Node.CommitIndex == 0 || snapshot.Node.CommitIndex != snapshot.Node.LastIndex {
		t.Fatalf("commit=%d last=%d", snapshot.Node.CommitIndex, snapshot.Node.LastIndex)
	}
	if len(snapshot.Log) == 0 || !snapshot.Log[len(snapshot.Log)-1].Committed {
		t.Fatalf("expected a committed log entry in /state: %+v", snapshot.Log)
	}
}

func TestHandlersRejectMissingNode(t *testing.T) {
	ts := httptest.NewServer(httpapi.NewServer(nil).Handler())
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/put", "application/json", strings.NewReader(`{"Key":"alpha","Val":"beta"}`))
	if err != nil {
		t.Fatalf("POST /put: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("POST /put status = %d, want %d", resp.StatusCode, http.StatusServiceUnavailable)
	}

	stateResp, err := http.Get(ts.URL + "/state")
	if err != nil {
		t.Fatalf("GET /state: %v", err)
	}
	_ = stateResp.Body.Close()
	if stateResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /state status = %d, want %d", stateResp.StatusCode, http.StatusServiceUnavailable)
	}
}
