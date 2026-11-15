package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	ID      any             `json:"id"`
}

type settings struct {
	Enabled      bool   `json:"enabled"`
	ListenAddr   string `json:"listenAddr"`
	BearerToken  string `json:"bearerToken"`
	IntervalSec  int    `json:"intervalSec"`
}

type hostReply struct {
	result json.RawMessage
	err    string
}

var (
	mu       sync.Mutex
	nextHost = int64(1)
	pending  = map[int64]chan hostReply{}
	outMu    sync.Mutex

	cacheMu     sync.Mutex
	cachedText  string
	cachedAt    time.Time
	lastError   string

	srvMu      sync.Mutex
	httpSrv    *http.Server
	srvAddr    string
	srvToken   string
	srvCancel  context.CancelFunc
)

func main() {
	go loopRefresh()
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 64*1024), 8<<20)
	for in.Scan() {
		line := append([]byte(nil), in.Bytes()...)
		if len(line) == 0 {
			continue
		}
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(line, &probe); err != nil {
			continue
		}
		if _, hasMethod := probe["method"]; !hasMethod {
			var resp struct {
				ID     any             `json:"id"`
				Result json.RawMessage `json:"result"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(line, &resp); err != nil {
				continue
			}
			idNum, ok := asInt64(resp.ID)
			if !ok {
				continue
			}
			mu.Lock()
			ch := pending[idNum]
			delete(pending, idNum)
			mu.Unlock()
			if ch == nil {
				continue
			}
			msg := ""
			if resp.Error != nil {
				msg = resp.Error.Message
			}
			ch <- hostReply{result: resp.Result, err: msg}
			continue
		}
		var req request
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}
		go handleRequest(req)
	}
}

func handleRequest(req request) {
	switch req.Method {
	case "fleet.handshake", "fleet.ping", "ext.activate", "ext.health", "ext.upgrade":
		reply(req.ID, map[string]any{"ok": true})
	case "ext.deactivate":
		stopHTTP()
		reply(req.ID, map[string]any{"ok": true})
	case "fleet.shutdown":
		stopHTTP()
		reply(req.ID, map[string]any{"ok": true})
		os.Exit(0)
	case "ext.metrics.getSettings":
		st, err := loadSettings()
		if err != nil {
			replyErr(req.ID, err.Error())
			return
		}
		reply(req.ID, publicSettings(st))
	case "ext.metrics.saveSettings":
		handleSave(req.ID, req.Params)
	case "ext.metrics.preview":
		text, err := ensureFresh(true)
		if err != nil {
			replyErr(req.ID, err.Error())
			return
		}
		reply(req.ID, map[string]any{"text": text, "scrapeURL": scrapeURLFromSettings()})
	case "ext.metrics.scrapeURL":
		st, err := loadSettings()
		if err != nil {
			replyErr(req.ID, err.Error())
			return
		}
		reply(req.ID, map[string]any{
			"url":           scrapeURL(st.ListenAddr),
			"listening":     httpListening(),
			"lastSuccessAt": lastSuccessSnapshot(),
			"lastError":     lastErrorSnapshot(),
		})
	default:
		replyErr(req.ID, fmt.Sprintf("method not found: %s", req.Method))
	}
}

func handleSave(id any, params json.RawMessage) {
	var p struct {
		Enabled     bool   `json:"enabled"`
		ListenAddr  string `json:"listenAddr"`
		BearerToken string `json:"bearerToken"`
		IntervalSec int    `json:"intervalSec"`
	}
	if err := json.Unmarshal(params, &p); err != nil {
		replyErr(id, "invalid settings")
		return
	}
	addr, err := normalizeListenAddr(p.ListenAddr)
	if err != nil {
		replyErr(id, err.Error())
		return
	}
	st := settings{
		Enabled:     p.Enabled,
		ListenAddr:  addr,
		BearerToken: strings.TrimSpace(p.BearerToken),
		IntervalSec: p.IntervalSec,
	}
	if st.IntervalSec < 5 || st.IntervalSec > 3600 {
		st.IntervalSec = 15
	}
	if err := saveSettings(&st); err != nil {
		replyErr(id, err.Error())
		return
	}
	if err := syncHTTP(&st); err != nil {
		replyErr(id, err.Error())
		return
	}
	reply(id, publicSettings(st))
}

func publicSettings(st settings) map[string]any {
	return map[string]any{
		"enabled":       st.Enabled,
		"listenAddr":    st.ListenAddr,
		"bearerToken":   st.BearerToken,
		"intervalSec":   st.IntervalSec,
		"scrapeURL":     scrapeURL(st.ListenAddr),
		"listening":     httpListening(),
		"lastSuccessAt": lastSuccessSnapshot(),
		"lastError":     lastErrorSnapshot(),
	}
}

func loopRefresh() {
	time.Sleep(2 * time.Second)
	for {
		st, err := loadSettings()
		interval := 15
		if err == nil && st.IntervalSec > 0 {
			interval = st.IntervalSec
		}
		if err == nil {
			_ = syncHTTP(&st)
			if st.Enabled {
				_, _ = ensureFresh(false)
			}
		}
		time.Sleep(time.Duration(interval) * time.Second)
	}
}

func syncHTTP(st *settings) error {
	if st == nil || !st.Enabled {
		stopHTTP()
		return nil
	}
	addr, err := normalizeListenAddr(st.ListenAddr)
	if err != nil {
		return err
	}
	token := st.BearerToken
	srvMu.Lock()
	defer srvMu.Unlock()
	if httpSrv != nil && srvAddr == addr && srvToken == token {
		return nil
	}
	stopHTTPLocked()
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if token != "" {
			auth := r.Header.Get("Authorization")
			want := "Bearer " + token
			if auth != want {
				w.Header().Set("WWW-Authenticate", `Bearer realm="fleet-metrics"`)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		text, err := ensureFresh(false)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(text))
	})
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	srv := &http.Server{Handler: mux}
	httpSrv = srv
	srvAddr = addr
	srvToken = token
	srvCancel = cancel
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	go func() {
		_ = srv.Serve(ln)
	}()
	return nil
}

func stopHTTP() {
	srvMu.Lock()
	defer srvMu.Unlock()
	stopHTTPLocked()
}

func stopHTTPLocked() {
	if httpSrv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = httpSrv.Shutdown(ctx)
	cancel()
	httpSrv = nil
	srvAddr = ""
	srvToken = ""
	if srvCancel != nil {
		srvCancel()
		srvCancel = nil
	}
}

func httpListening() bool {
	srvMu.Lock()
	defer srvMu.Unlock()
	return httpSrv != nil
}

func scrapeURLFromSettings() string {
	st, err := loadSettings()
	if err != nil {
		return scrapeURL(defaultListenAddr)
	}
	return scrapeURL(st.ListenAddr)
}

func ensureFresh(force bool) (string, error) {
	st, err := loadSettings()
	if err != nil {
		return "", err
	}
	interval := time.Duration(st.IntervalSec) * time.Second
	if interval < 5*time.Second {
		interval = 15 * time.Second
	}
	cacheMu.Lock()
	age := time.Since(cachedAt)
	text := cachedText
	cacheMu.Unlock()
	if !force && text != "" && age < interval {
		return text, nil
	}
	snap, err := collectSnapshot()
	if err != nil {
		setLastError(err.Error())
		if text != "" {
			return text, nil
		}
		return "", err
	}
	out := renderOpenMetrics(snap)
	cacheMu.Lock()
	cachedText = out
	cachedAt = time.Now()
	cacheMu.Unlock()
	setLastError("")
	return out, nil
}

func collectSnapshot() (snapshot, error) {
	snap := snapshot{}
	raw, err := hostCall("fleet.torrents.list", map[string]any{})
	if err != nil {
		snap.PrimaryUp = false
	} else {
		snap.PrimaryUp = true
		var wrap struct {
			Torrents []struct {
				State    string `json:"state"`
				UpRate   int64  `json:"upRate"`
				DownRate int64  `json:"downRate"`
			} `json:"torrents"`
		}
		_ = json.Unmarshal(raw, &wrap)
		for _, t := range wrap.Torrents {
			snap.Torrents = append(snap.Torrents, torrentRow{
				State: t.State, UpRate: t.UpRate, DownRate: t.DownRate,
			})
		}
	}

	if raw, err := hostCall("fleet.gateways.list", map[string]any{}); err == nil {
		var wrap struct {
			Clients []struct {
				Kind    string `json:"kind"`
				Enabled bool   `json:"enabled"`
			} `json:"clients"`
		}
		_ = json.Unmarshal(raw, &wrap)
		for _, c := range wrap.Clients {
			snap.Clients = append(snap.Clients, clientRow{Kind: c.Kind, Enabled: c.Enabled})
		}
	}

	if raw, err := hostCall("fleet.system.status", map[string]any{}); err == nil {
		var wrap struct {
			Disks []struct {
				Path  string `json:"path"`
				Free  uint64 `json:"free"`
				Total uint64 `json:"total"`
			} `json:"disks"`
			Load *struct {
				Load1  float64 `json:"load1"`
				Load5  float64 `json:"load5"`
				Load15 float64 `json:"load15"`
			} `json:"load"`
		}
		_ = json.Unmarshal(raw, &wrap)
		for _, d := range wrap.Disks {
			snap.Disks = append(snap.Disks, diskRow{Root: d.Path, Free: d.Free, Total: d.Total})
		}
		if wrap.Load != nil {
			l1, l5, l15 := wrap.Load.Load1, wrap.Load.Load5, wrap.Load.Load15
			snap.Load1, snap.Load5, snap.Load15 = &l1, &l5, &l15
		}
	}

	if raw, err := hostCall("fleet.jobs.list", map[string]any{"limit": 500}); err == nil {
		var wrap struct {
			Jobs []struct {
				Status string `json:"status"`
				Kind   string `json:"kind"`
			} `json:"jobs"`
		}
		_ = json.Unmarshal(raw, &wrap)
		for _, j := range wrap.Jobs {
			snap.Jobs = append(snap.Jobs, jobRow{Status: j.Status, Kind: j.Kind})
		}
	}
	return snap, nil
}

func setLastError(msg string) {
	cacheMu.Lock()
	lastError = msg
	cacheMu.Unlock()
}

func lastErrorSnapshot() string {
	cacheMu.Lock()
	defer cacheMu.Unlock()
	return lastError
}

func lastSuccessSnapshot() string {
	cacheMu.Lock()
	defer cacheMu.Unlock()
	if cachedAt.IsZero() {
		return ""
	}
	return cachedAt.UTC().Format(time.RFC3339)
}

func loadSettings() (settings, error) {
	raw, err := hostCall("fleet.storage.get", map[string]any{"key": "settings"})
	if err != nil {
		return settings{}, err
	}
	st := settings{
		Enabled:     false,
		ListenAddr:  defaultListenAddr,
		IntervalSec: 15,
	}
	if string(raw) == "null" || len(raw) == 0 {
		return st, nil
	}
	_ = json.Unmarshal(raw, &st)
	if addr, err := normalizeListenAddr(st.ListenAddr); err == nil {
		st.ListenAddr = addr
	} else {
		st.ListenAddr = defaultListenAddr
	}
	if st.IntervalSec < 5 || st.IntervalSec > 3600 {
		st.IntervalSec = 15
	}
	return st, nil
}

func saveSettings(st *settings) error {
	wire := map[string]any{
		"enabled":     st.Enabled,
		"listenAddr":  st.ListenAddr,
		"bearerToken": st.BearerToken,
		"intervalSec": st.IntervalSec,
	}
	_, err := hostCall("fleet.storage.put", map[string]any{"key": "settings", "value": wire})
	return err
}

func hostCall(method string, params any) (json.RawMessage, error) {
	ch := make(chan hostReply, 1)
	mu.Lock()
	id := nextHost
	nextHost++
	pending[id] = ch
	mu.Unlock()
	b, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params, "id": id})
	if err != nil {
		mu.Lock()
		delete(pending, id)
		mu.Unlock()
		return nil, err
	}
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
	select {
	case reply := <-ch:
		if reply.err != "" {
			return nil, fmt.Errorf("%s", reply.err)
		}
		if len(reply.result) == 0 {
			return json.RawMessage("null"), nil
		}
		return reply.result, nil
	case <-time.After(60 * time.Second):
		mu.Lock()
		delete(pending, id)
		mu.Unlock()
		return nil, fmt.Errorf("host call timeout")
	}
}

func reply(id any, result any) {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "result": result, "id": id})
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
}

func replyErr(id any, msg string) {
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"error":   map[string]any{"code": -32000, "message": msg},
		"id":      id,
	})
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}
