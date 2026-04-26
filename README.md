# endpoint-watch

A tiny Go application that checks a list of HTTP endpoints and sends a notification when one is not responding correctly.

No Docker required. No third-party Go dependencies. Build a single binary and run it directly.

## Features

- HTTP/HTTPS endpoint checks
- Per-endpoint or global interval
- Per-endpoint or global timeout
- Expected HTTP status validation
- Optional response body substring validation
- Optional maximum response-time validation
- Failure threshold to avoid noisy one-off alerts
- Recovery notification when an endpoint comes back
- Optional log file output in addition to stdout
- Optional JSON status file with current endpoint state
- Optional custom DNS server for checks and notifications
- Notifications via:
  - generic JSON webhook
  - ntfy
  - Slack-compatible incoming webhook
- Graceful shutdown with Ctrl+C / SIGTERM

## Quick start

```bash
go run . -config config.example.json
```

Or build a binary:

```bash
go build -o endpoint-watch .
./endpoint-watch -config config.example.json
```

## Configuration

Copy the example config:

```bash
cp config.example.json config.json
```

Edit `config.json` and enable at least one notification provider.

### Minimal config

```json
{
  "check_interval": "30s",
  "request_timeout": "5s",
  "failure_threshold": 2,
  "recovery_threshold": 1,
  "log_output_file": "logs/endpoint-watch.log",
  "status_output_file": "status/endpoint-status.json",
  "dns_server": "1.1.1.1:53",
  "notifications": {
    "ntfy": {
      "enabled": true,
      "url": "https://ntfy.sh/my-private-topic",
      "access_token": "tk_change_me"
    }
  },
  "endpoints": [
    {
      "name": "My app",
      "url": "https://app.example.com/health",
      "expected_status": 200,
      "expected_body_contains": "ok"
    }
  ]
}
```

Set `log_output_file` to write logs to a file while still keeping them on stdout. Parent directories are created automatically.

Set `status_output_file` to keep a JSON snapshot of all endpoint states on disk. The file is updated after each check and includes the current status, last check time, last error, and consecutive success/failure counts.

Set `dns_server` to force hostname lookups through a specific resolver for endpoint checks and notification requests. You can use either `1.1.1.1` or `1.1.1.1:53`; port `53` is assumed when omitted.

For private ntfy topics, set `notifications.ntfy.access_token`. It is sent as an `Authorization: Bearer ...` header on publish requests.

## Notification behavior

An endpoint is marked down only after `failure_threshold` consecutive failures. A recovery notification is sent after `recovery_threshold` consecutive successful checks.

This avoids noisy alerts from a single transient network failure.

## systemd example

Use the included [endpoint-watch.service](/C:/Users/Yannick/Codex/endpoint-watch/endpoint-watch.service) template, or create `/etc/systemd/system/endpoint-watch.service` with:

```ini
[Unit]
Description=Endpoint Watch
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/endpoint-watch -config /etc/endpoint-watch/config.json
Restart=always
RestartSec=5
User=endpoint-watch
Group=endpoint-watch

[Install]
WantedBy=multi-user.target
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now endpoint-watch
sudo systemctl status endpoint-watch
```
