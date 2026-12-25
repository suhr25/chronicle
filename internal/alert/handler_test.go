package alert

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/suhr25/chronicle/internal/query"
)

func TestHandlerCRUDEvaluateAndRedactSecret(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	store, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	engine := NewEngine(EngineOptions{
		Store: store,
		Query: &fakeQuery{value: 4},
		Now:   func() time.Time { return time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC) },
	})
	srv := httptest.NewServer(NewHandler(store, engine).Handler())
	t.Cleanup(srv.Close)

	createBody := `{
		"name":"high errors",
		"query":"logs severity>=error | count",
		"condition":">",
		"threshold":3,
		"for":"0s",
		"webhook_url":"http://example.invalid/hook",
		"webhook_secret":"top-secret",
		"severity":"critical"
	}`
	resp := postAlert(t, srv.URL+"/v1/alerts/rules", createBody)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", resp.StatusCode, readBody(t, resp))
	}
	var created Rule
	decodeAlert(t, resp, &created)
	_ = resp.Body.Close()
	if created.ID == "" || created.Name != "high errors" {
		t.Fatalf("created = %+v", created)
	}
	if created.WebhookSecret != "" {
		t.Fatal("create response leaked webhook_secret")
	}
	if created.Target != TargetLogs || created.Interval != 30*time.Second {
		t.Fatalf("defaults = %+v", created)
	}

	listResp := getAlert(t, srv.URL+"/v1/alerts/rules")
	if listResp.StatusCode != http.StatusOK {
		_ = listResp.Body.Close()
		t.Fatalf("list status=%d", listResp.StatusCode)
	}
	var listed rulesResponse
	decodeAlert(t, listResp, &listed)
	_ = listResp.Body.Close()
	if len(listed.Rules) != 1 || listed.Rules[0].WebhookSecret != "" {
		t.Fatalf("list = %+v", listed)
	}

	getResp := getAlert(t, srv.URL+"/v1/alerts/rules/"+created.ID)
	if getResp.StatusCode != http.StatusOK {
		_ = getResp.Body.Close()
		t.Fatalf("get status=%d", getResp.StatusCode)
	}
	var fetched Rule
	decodeAlert(t, getResp, &fetched)
	_ = getResp.Body.Close()
	if fetched.WebhookSecret != "" {
		t.Fatal("get response leaked webhook_secret")
	}

	updateBody := `{
		"name":"high errors",
		"query":"logs severity>=error | count",
		"condition":">=",
		"threshold":4,
		"severity":"warning",
		"enabled":true
	}`
	putResp := putAlert(t, srv.URL+"/v1/alerts/rules/"+created.ID, updateBody)
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("put status=%d body=%s", putResp.StatusCode, readBody(t, putResp))
	}
	_ = putResp.Body.Close()
	stored, err := store.Get(created.ID)
	if err != nil {
		t.Fatalf("store get: %v", err)
	}
	if stored.WebhookSecret != "top-secret" {
		t.Fatalf("update dropped secret: %q", stored.WebhookSecret)
	}
	if stored.Condition != ConditionGTE || stored.Threshold != 4 {
		t.Fatalf("updated = %+v", stored)
	}

	evalResp := postAlert(t, srv.URL+"/v1/alerts/rules/"+created.ID+"/evaluate", `{}`)
	if evalResp.StatusCode != http.StatusOK {
		t.Fatalf("evaluate status=%d body=%s", evalResp.StatusCode, readBody(t, evalResp))
	}
	var eval EvalResult
	decodeAlert(t, evalResp, &eval)
	_ = evalResp.Body.Close()
	if len(eval.Series) != 1 || eval.Series[0].State != StateFiring {
		t.Fatalf("eval = %+v", eval)
	}

	activeResp := getAlert(t, srv.URL+"/v1/alerts")
	var active alertsResponse
	decodeAlert(t, activeResp, &active)
	_ = activeResp.Body.Close()
	if len(active.Alerts) != 1 || active.Alerts[0].State != StateFiring {
		t.Fatalf("active = %+v", active)
	}

	histResp := getAlert(t, srv.URL+"/v1/alerts/history")
	var hist historyResponse
	decodeAlert(t, histResp, &hist)
	_ = histResp.Body.Close()
	if len(hist.Events) == 0 {
		t.Fatal("expected history events")
	}

	reloaded, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	again, err := reloaded.Get(created.ID)
	if err != nil {
		t.Fatalf("reloaded get: %v", err)
	}
	if again.WebhookSecret != "top-secret" || again.Name != "high errors" {
		t.Fatalf("reloaded = %+v", again)
	}

	delReq, err := http.NewRequestWithContext(context.Background(), http.MethodDelete, srv.URL+"/v1/alerts/rules/"+created.ID, nil)
	if err != nil {
		t.Fatalf("delete request: %v", err)
	}
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status=%d", delResp.StatusCode)
	}
	missing := getAlert(t, srv.URL+"/v1/alerts/rules/"+created.ID)
	_ = missing.Body.Close()
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("missing status=%d", missing.StatusCode)
	}
	if got := engine.Active(); len(got) != 0 {
		t.Fatalf("active after delete = %+v", got)
	}
}

func TestHandlerRejectsInvalidRule(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore()
	engine := NewEngine(EngineOptions{Store: store, Query: &fakeQuery{}})
	srv := httptest.NewServer(NewHandler(store, engine).Handler())
	t.Cleanup(srv.Close)

	cases := []string{
		`{"name":"bad","query":"logs |||","condition":">","threshold":1}`,
		`{"name":"bad","query":"logs | count","condition":"~~","threshold":1}`,
		`{"name":"bad","query":"logs | count","condition":">","threshold":1,"webhook_url":"ftp://example.invalid"}`,
	}
	for _, body := range cases {
		resp := postAlert(t, srv.URL+"/v1/alerts/rules", body)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("body %s status=%d, want 400", body, resp.StatusCode)
		}
		_ = resp.Body.Close()
	}
}

func TestConcurrentRuleAccess(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore()
	engine := NewEngine(EngineOptions{
		Store: store,
		Query: &fakeQuery{value: 1},
	})
	srv := httptest.NewServer(NewHandler(store, engine).Handler())
	t.Cleanup(srv.Close)

	created, err := store.Create(Rule{
		Name:      "race",
		Query:     `logs | count`,
		Condition: ConditionGT,
		Threshold: 0,
		Enabled:   true,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp := getAlert(t, srv.URL+"/v1/alerts/rules")
			_ = resp.Body.Close()
			eval := postAlert(t, srv.URL+"/v1/alerts/rules/"+created.ID+"/evaluate", `{}`)
			_ = eval.Body.Close()
			active := getAlert(t, srv.URL+"/v1/alerts")
			_ = active.Body.Close()
			_ = engine.Stats()
		}()
	}
	wg.Wait()
}

func postAlert(t *testing.T, rawURL, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, rawURL, bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", rawURL, err)
	}
	return resp
}

func putAlert(t *testing.T, rawURL, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPut, rawURL, bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT %s: %v", rawURL, err)
	}
	return resp
}

func getAlert(t *testing.T, rawURL string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, rawURL, nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", rawURL, err)
	}
	return resp
}

func decodeAlert(t *testing.T, resp *http.Response, dest any) {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	if err := json.NewDecoder(resp.Body).Decode(dest); err != nil {
		t.Fatalf("decode: %v", err)
	}
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		t.Fatalf("read: %v", err)
	}
	return buf.String()
}

func TestQueryInterfaceCompiles(t *testing.T) {
	t.Parallel()
	var _ Querier = (*query.Engine)(nil)
}
