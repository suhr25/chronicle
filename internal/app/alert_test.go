package app

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestAlertAPIThroughApp(t *testing.T) {
	t.Parallel()

	cfg := testConfig()
	cfg.Storage.DataDir = t.TempDir()
	cfg.Ingest.FlushInterval = 10 * time.Millisecond

	store := NewStorage(cfg.Storage)
	httpServer := NewHTTPServer(cfg.Server, testLogger())
	ing := NewIngest(cfg.Ingest, store, httpServer, testLogger())
	alerts := NewAlert(cfg.Storage, store, httpServer, testLogger())

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	if err := store.Start(ctx); err != nil {
		t.Fatalf("storage Start: %v", err)
	}
	if err := ing.Start(ctx); err != nil {
		t.Fatalf("ingest Start: %v", err)
	}
	if err := alerts.Start(ctx); err != nil {
		t.Fatalf("alert Start: %v", err)
	}
	if err := httpServer.Start(ctx); err != nil {
		t.Fatalf("http Start: %v", err)
	}
	t.Cleanup(func() {
		_ = httpServer.Stop(context.Background())
		_ = alerts.Stop(context.Background())
		_ = ing.Stop(context.Background())
		_ = store.Stop(context.Background())
	})

	base := "http://" + httpServer.Addr()
	postJSON(t, base+"/v1/logs", `{"logs":[{"severity":"error","service":"checkout","body":"payment timeout"}]}`)

	body := `{"name":"checkout errors","query":"logs service=\"checkout\" severity>=error","condition":">","threshold":0,"for":"0s","window":"5m"}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/alerts/rules", bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", resp.StatusCode, readAll(t, resp))
	}
	var created struct {
		ID            string `json:"id"`
		WebhookSecret string `json:"webhook_secret"`
	}
	decodeResp(t, resp, &created)
	if created.ID == "" {
		t.Fatal("missing rule id")
	}
	if created.WebhookSecret != "" {
		t.Fatal("secret leaked")
	}

	evalReq, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/alerts/rules/"+created.ID+"/evaluate", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		t.Fatalf("eval request: %v", err)
	}
	evalResp, err := http.DefaultClient.Do(evalReq)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	defer func() { _ = evalResp.Body.Close() }()
	if evalResp.StatusCode != http.StatusOK {
		t.Fatalf("evaluate status=%d body=%s", evalResp.StatusCode, readAll(t, evalResp))
	}
	var eval struct {
		Series []struct {
			State string  `json:"state"`
			Value float64 `json:"value"`
		} `json:"series"`
	}
	if err := json.NewDecoder(evalResp.Body).Decode(&eval); err != nil {
		t.Fatalf("decode eval: %v", err)
	}
	if len(eval.Series) != 1 || eval.Series[0].Value < 1 || eval.Series[0].State != "firing" {
		t.Fatalf("eval = %+v", eval)
	}
}

func TestAlertStopWithoutStart(t *testing.T) {
	t.Parallel()

	a := NewAlert(testConfig().Storage, nil, nil, nil)
	if err := a.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}
