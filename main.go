package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

type Config struct {
	CheckInterval     Duration           `json:"check_interval"`
	RequestTimeout    Duration           `json:"request_timeout"`
	FailureThreshold  int                `json:"failure_threshold"`
	RecoveryThreshold int                `json:"recovery_threshold"`
	NotifyOnStart     bool               `json:"notify_on_start"`
	LogOutputFile     string             `json:"log_output_file"`
	StatusOutputFile  string             `json:"status_output_file"`
	DNSServer         string             `json:"dns_server"`
	Notifications     NotificationConfig `json:"notifications"`
	Endpoints         []EndpointConfig   `json:"endpoints"`
}

type EndpointConfig struct {
	Name                 string            `json:"name"`
	URL                  string            `json:"url"`
	Method               string            `json:"method"`
	Headers              map[string]string `json:"headers"`
	Body                 string            `json:"body"`
	ExpectedStatus       int               `json:"expected_status"`
	ExpectedBodyContains string            `json:"expected_body_contains"`
	Interval             Duration          `json:"interval"`
	Timeout              Duration          `json:"timeout"`
	MaxResponseTime      Duration          `json:"max_response_time"`
}

type NotificationConfig struct {
	Webhook WebhookConfig `json:"webhook"`
	Ntfy    NtfyConfig    `json:"ntfy"`
	Slack   SlackConfig   `json:"slack"`
}

type WebhookConfig struct {
	Enabled bool   `json:"enabled"`
	URL     string `json:"url"`
}

type NtfyConfig struct {
	Enabled     bool   `json:"enabled"`
	URL         string `json:"url"`
	AccessToken string `json:"access_token"`
	Priority    string `json:"priority"`
	Tags        string `json:"tags"`
}

type SlackConfig struct {
	Enabled bool   `json:"enabled"`
	URL     string `json:"url"`
}

// Duration wraps time.Duration so JSON values like "30s", "5m", "1h" work.
type Duration struct {
	time.Duration
}

func (d *Duration) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw == "" {
		return nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", raw, err)
	}
	d.Duration = parsed
	return nil
}

type CheckResult struct {
	Endpoint     EndpointConfig
	OK           bool
	StatusCode   int
	Duration     time.Duration
	ErrorMessage string
	CheckedAt    time.Time
}

type EndpointState struct {
	IsDown           bool
	ConsecutiveFails int
	ConsecutiveOKs   int
	LastErrorMessage string
}

type StatusFile struct {
	UpdatedAt time.Time              `json:"updated_at"`
	Endpoints []EndpointStatusRecord `json:"endpoints"`
}

type EndpointStatusRecord struct {
	Name             string    `json:"name"`
	URL              string    `json:"url"`
	Status           string    `json:"status"`
	LastCheckOK      bool      `json:"last_check_ok"`
	LastStatusCode   int       `json:"last_status_code,omitempty"`
	LastDuration     string    `json:"last_duration"`
	LastError        string    `json:"last_error,omitempty"`
	LastCheckedAt    time.Time `json:"last_checked_at"`
	ConsecutiveFails int       `json:"consecutive_fails"`
	ConsecutiveOKs   int       `json:"consecutive_oks"`
}

type StatusWriter struct {
	path      string
	mu        sync.Mutex
	order     []string
	endpoints map[string]EndpointStatusRecord
}

type Notifier interface {
	Notify(ctx context.Context, title, message, status string) error
}

type MultiNotifier struct {
	notifiers []Notifier
}

func (m MultiNotifier) Notify(ctx context.Context, title, message, status string) error {
	if len(m.notifiers) == 0 {
		log.Printf("notification skipped; no providers enabled: %s - %s", title, message)
		return nil
	}
	var errs []string
	for _, n := range m.notifiers {
		if err := n.Notify(ctx, title, message, status); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

type WebhookNotifier struct {
	url    string
	client *http.Client
}

func (w WebhookNotifier) Notify(ctx context.Context, title, message, status string) error {
	payload := map[string]string{
		"title":   title,
		"message": message,
		"status":  status,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return doNotificationRequest(w.client, req)
}

type NtfyNotifier struct {
	url         string
	accessToken string
	priority    string
	tags        string
	client      *http.Client
}

func (n NtfyNotifier) Notify(ctx context.Context, title, message, status string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.url, strings.NewReader(message))
	if err != nil {
		return err
	}
	req.Header.Set("Title", title)
	if n.accessToken != "" {
		req.Header.Set("Authorization", "Bearer "+n.accessToken)
	}
	if n.priority != "" {
		req.Header.Set("Priority", n.priority)
	}
	if n.tags != "" {
		req.Header.Set("Tags", n.tags)
	}
	return doNotificationRequest(n.client, req)
}

type SlackNotifier struct {
	url    string
	client *http.Client
}

func (s SlackNotifier) Notify(ctx context.Context, title, message, status string) error {
	emoji := ":information_source:"
	if status == "down" {
		emoji = ":rotating_light:"
	} else if status == "up" {
		emoji = ":white_check_mark:"
	}
	payload := map[string]string{
		"text": fmt.Sprintf("%s *%s*\n%s", emoji, title, message),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return doNotificationRequest(s.client, req)
}

func doNotificationRequest(client *http.Client, req *http.Request) error {
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("notification provider returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func main() {
	configPath := flag.String("config", "config.json", "path to JSON configuration file")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}
	logFile, err := configureLogging(cfg.LogOutputFile)
	if err != nil {
		log.Fatalf("failed to configure logging: %v", err)
	}
	if logFile != nil {
		defer logFile.Close()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	notifier := buildNotifier(cfg.Notifications, cfg.DNSServer)
	statusWriter := newStatusWriter(cfg.StatusOutputFile, cfg.Endpoints)
	logEnabledNotifiers(cfg.Notifications)
	logDNSConfiguration(cfg.DNSServer)
	logStatusOutputConfiguration(cfg.StatusOutputFile)
	if cfg.NotifyOnStart {
		_ = notifier.Notify(ctx, "endpoint-watch started", fmt.Sprintf("Monitoring %d endpoint(s).", len(cfg.Endpoints)), "info")
	}

	log.Printf("endpoint-watch started; monitoring %d endpoint(s)", len(cfg.Endpoints))

	var wg sync.WaitGroup
	for _, endpoint := range cfg.Endpoints {
		ep := applyEndpointDefaults(endpoint, cfg)
		wg.Add(1)
		go func(ep EndpointConfig) {
			defer wg.Done()
			monitorEndpoint(ctx, ep, cfg, notifier, statusWriter)
		}(ep)
	}

	<-ctx.Done()
	log.Println("shutdown requested")
	wg.Wait()
	log.Println("endpoint-watch stopped")
}

func configureLogging(path string) (*os.File, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}

	dir := filepath.Dir(path)
	if dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}

	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}

	log.SetOutput(io.MultiWriter(os.Stdout, file))
	return file, nil
}

func loadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, err
	}

	if cfg.CheckInterval.Duration == 0 {
		cfg.CheckInterval.Duration = 30 * time.Second
	}
	if cfg.RequestTimeout.Duration == 0 {
		cfg.RequestTimeout.Duration = 5 * time.Second
	}
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 1
	}
	if cfg.RecoveryThreshold <= 0 {
		cfg.RecoveryThreshold = 1
	}
	if len(cfg.Endpoints) == 0 {
		return Config{}, errors.New("at least one endpoint is required")
	}
	for i, ep := range cfg.Endpoints {
		if strings.TrimSpace(ep.Name) == "" {
			return Config{}, fmt.Errorf("endpoint at index %d is missing name", i)
		}
		if strings.TrimSpace(ep.URL) == "" {
			return Config{}, fmt.Errorf("endpoint %q is missing url", ep.Name)
		}
	}
	return cfg, nil
}

func applyEndpointDefaults(ep EndpointConfig, cfg Config) EndpointConfig {
	if ep.Method == "" {
		ep.Method = http.MethodGet
	}
	ep.Method = strings.ToUpper(ep.Method)
	if ep.ExpectedStatus == 0 {
		ep.ExpectedStatus = http.StatusOK
	}
	if ep.Interval.Duration == 0 {
		ep.Interval.Duration = cfg.CheckInterval.Duration
	}
	if ep.Timeout.Duration == 0 {
		ep.Timeout.Duration = cfg.RequestTimeout.Duration
	}
	return ep
}

func buildNotifier(cfg NotificationConfig, dnsServer string) MultiNotifier {
	client := newHTTPClient(10*time.Second, dnsServer)
	var notifiers []Notifier
	if cfg.Webhook.Enabled && cfg.Webhook.URL != "" {
		notifiers = append(notifiers, WebhookNotifier{url: cfg.Webhook.URL, client: client})
	}
	if cfg.Ntfy.Enabled && cfg.Ntfy.URL != "" {
		notifiers = append(notifiers, NtfyNotifier{
			url:         cfg.Ntfy.URL,
			accessToken: cfg.Ntfy.AccessToken,
			priority:    cfg.Ntfy.Priority,
			tags:        cfg.Ntfy.Tags,
			client:      client,
		})
	}
	if cfg.Slack.Enabled && cfg.Slack.URL != "" {
		notifiers = append(notifiers, SlackNotifier{url: cfg.Slack.URL, client: client})
	}
	return MultiNotifier{notifiers: notifiers}
}

func logEnabledNotifiers(cfg NotificationConfig) {
	var enabled []string
	if cfg.Webhook.Enabled && cfg.Webhook.URL != "" {
		enabled = append(enabled, "webhook")
	}
	if cfg.Ntfy.Enabled && cfg.Ntfy.URL != "" {
		enabled = append(enabled, "ntfy")
	}
	if cfg.Slack.Enabled && cfg.Slack.URL != "" {
		enabled = append(enabled, "slack")
	}

	if len(enabled) == 0 {
		log.Println("enabled notifiers: none")
		return
	}

	log.Printf("enabled notifiers: %s", strings.Join(enabled, ", "))
}

func logDNSConfiguration(dnsServer string) {
	if strings.TrimSpace(dnsServer) == "" {
		log.Println("dns server: system default")
		return
	}

	log.Printf("dns server: %s", normalizeDNSServer(dnsServer))
}

func logStatusOutputConfiguration(path string) {
	if strings.TrimSpace(path) == "" {
		log.Println("status output file: disabled")
		return
	}

	log.Printf("status output file: %s", path)
}

func monitorEndpoint(ctx context.Context, ep EndpointConfig, cfg Config, notifier Notifier, statusWriter *StatusWriter) {
	state := EndpointState{}
	ticker := time.NewTicker(ep.Interval.Duration)
	defer ticker.Stop()

	result := checkEndpoint(ctx, ep, cfg.DNSServer)
	handleCheckResult(ctx, result, cfg, notifier, &state)
	if statusWriter != nil {
		statusWriter.Update(result, state)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			result := checkEndpoint(ctx, ep, cfg.DNSServer)
			handleCheckResult(ctx, result, cfg, notifier, &state)
			if statusWriter != nil {
				statusWriter.Update(result, state)
			}
		}
	}
}

func checkEndpoint(parent context.Context, ep EndpointConfig, dnsServer string) CheckResult {
	ctx, cancel := context.WithTimeout(parent, ep.Timeout.Duration)
	defer cancel()

	start := time.Now()
	result := CheckResult{Endpoint: ep, CheckedAt: start}

	var body io.Reader
	if ep.Body != "" {
		body = strings.NewReader(ep.Body)
	}

	req, err := http.NewRequestWithContext(ctx, ep.Method, ep.URL, body)
	if err != nil {
		result.ErrorMessage = fmt.Sprintf("request creation failed: %v", err)
		return result
	}
	for key, value := range ep.Headers {
		req.Header.Set(key, value)
	}

	client := newHTTPClient(ep.Timeout.Duration, dnsServer)
	resp, err := client.Do(req)
	result.Duration = time.Since(start)
	if err != nil {
		result.ErrorMessage = fmt.Sprintf("request failed: %v", err)
		return result
	}
	defer resp.Body.Close()

	result.StatusCode = resp.StatusCode
	responseBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if readErr != nil {
		result.ErrorMessage = fmt.Sprintf("response read failed: %v", readErr)
		return result
	}

	if resp.StatusCode != ep.ExpectedStatus {
		result.ErrorMessage = fmt.Sprintf("expected HTTP %d, got HTTP %d", ep.ExpectedStatus, resp.StatusCode)
		return result
	}
	if ep.ExpectedBodyContains != "" && !strings.Contains(string(responseBytes), ep.ExpectedBodyContains) {
		result.ErrorMessage = fmt.Sprintf("response body did not contain %q", ep.ExpectedBodyContains)
		return result
	}
	if ep.MaxResponseTime.Duration > 0 && result.Duration > ep.MaxResponseTime.Duration {
		result.ErrorMessage = fmt.Sprintf("response time %s exceeded limit %s", result.Duration.Round(time.Millisecond), ep.MaxResponseTime.Duration)
		return result
	}

	result.OK = true
	return result
}

func newHTTPClient(timeout time.Duration, dnsServer string) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if strings.TrimSpace(dnsServer) != "" {
		resolverDialer := &net.Dialer{Timeout: timeout}
		transport.DialContext = (&net.Dialer{
			Timeout: timeout,
			Resolver: &net.Resolver{
				PreferGo: true,
				Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
					return resolverDialer.DialContext(ctx, network, normalizeDNSServer(dnsServer))
				},
			},
		}).DialContext
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}
}

func normalizeDNSServer(server string) string {
	server = strings.TrimSpace(server)
	if server == "" {
		return ""
	}
	if _, _, err := net.SplitHostPort(server); err == nil {
		return server
	}
	return net.JoinHostPort(server, "53")
}

func newStatusWriter(path string, endpoints []EndpointConfig) *StatusWriter {
	if strings.TrimSpace(path) == "" {
		return nil
	}

	records := make(map[string]EndpointStatusRecord, len(endpoints))
	for _, ep := range endpoints {
		records[ep.Name] = EndpointStatusRecord{
			Name:   ep.Name,
			URL:    ep.URL,
			Status: "unknown",
		}
	}

	writer := &StatusWriter{
		path:      path,
		order:     make([]string, 0, len(endpoints)),
		endpoints: records,
	}
	for _, ep := range endpoints {
		writer.order = append(writer.order, ep.Name)
	}
	if err := writer.writeLocked(); err != nil {
		log.Printf("status file initialization error: %v", err)
	}
	return writer
}

func (w *StatusWriter) Update(result CheckResult, state EndpointState) {
	w.mu.Lock()
	defer w.mu.Unlock()

	status := "up"
	if state.IsDown {
		status = "down"
	} else if !result.OK {
		status = "failing"
	}

	w.endpoints[result.Endpoint.Name] = EndpointStatusRecord{
		Name:             result.Endpoint.Name,
		URL:              result.Endpoint.URL,
		Status:           status,
		LastCheckOK:      result.OK,
		LastStatusCode:   result.StatusCode,
		LastDuration:     result.Duration.Round(time.Millisecond).String(),
		LastError:        result.ErrorMessage,
		LastCheckedAt:    result.CheckedAt,
		ConsecutiveFails: state.ConsecutiveFails,
		ConsecutiveOKs:   state.ConsecutiveOKs,
	}

	if err := w.writeLocked(); err != nil {
		log.Printf("status file write error: %v", err)
	}
}

func (w *StatusWriter) writeLocked() error {
	dir := filepath.Dir(w.path)
	if dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}

	records := make([]EndpointStatusRecord, 0, len(w.order))
	for _, name := range w.order {
		record, ok := w.endpoints[name]
		if ok {
			records = append(records, record)
		}
	}

	payload, err := json.MarshalIndent(StatusFile{
		UpdatedAt: time.Now(),
		Endpoints: records,
	}, "", "  ")
	if err != nil {
		return err
	}

	tempPath := w.path + ".tmp"
	if err := os.WriteFile(tempPath, payload, 0o644); err != nil {
		return err
	}
	return os.Rename(tempPath, w.path)
}

func handleCheckResult(ctx context.Context, result CheckResult, cfg Config, notifier Notifier, state *EndpointState) {
	name := result.Endpoint.Name
	if result.OK {
		log.Printf("OK   %-25s status=%d duration=%s", name, result.StatusCode, result.Duration.Round(time.Millisecond))
		state.ConsecutiveFails = 0
		state.ConsecutiveOKs++
		if state.IsDown && state.ConsecutiveOKs >= cfg.RecoveryThreshold {
			state.IsDown = false
			title := fmt.Sprintf("%s recovered", name)
			message := fmt.Sprintf("%s is responding correctly again. Status: HTTP %d. Response time: %s.", result.Endpoint.URL, result.StatusCode, result.Duration.Round(time.Millisecond))
			if err := notifier.Notify(ctx, title, message, "up"); err != nil {
				log.Printf("notification error for %s recovery: %v", name, err)
			}
		}
		return
	}

	log.Printf("FAIL %-25s error=%s", name, result.ErrorMessage)
	state.ConsecutiveOKs = 0
	state.ConsecutiveFails++
	state.LastErrorMessage = result.ErrorMessage

	if !state.IsDown && state.ConsecutiveFails >= cfg.FailureThreshold {
		state.IsDown = true
		title := fmt.Sprintf("%s is down", name)
		message := fmt.Sprintf("%s is not responding correctly after %d consecutive failure(s). Error: %s", result.Endpoint.URL, state.ConsecutiveFails, result.ErrorMessage)
		if err := notifier.Notify(ctx, title, message, "down"); err != nil {
			log.Printf("notification error for %s failure: %v", name, err)
		}
	}
}
