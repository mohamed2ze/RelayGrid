package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/mohamed2ze/RelayGrid/internal/crypto"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "relayctl error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 {
		printUsage(out)
		return nil
	}
	switch args[0] {
	case "tenant":
		return cmdTenant(args[1:], out)
	case "key":
		return cmdKey(args[1:], out)
	case "endpoint":
		return cmdEndpoint(args[1:], out)
	case "event":
		return cmdEvent(args[1:], out)
	case "dlq":
		return cmdDLQ(args[1:], out)
	case "verify-signature":
		return cmdVerifySignature(args[1:], out)
	case "help", "-h", "--help":
		printUsage(out)
		return nil
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `RelayGrid CLI (relayctl)

Environment:
  RELAYGRID_URL      API base URL (default: http://localhost:8080)
  RELAYGRID_TOKEN    Bearer API key or admin token

Commands:
  tenant create --name <name>
  key create --tenant <id> --scope <ingest|manage|read>
  endpoint create --tenant <id> --url <url> --events <csv> [--rps 50] [--concurrency 10] [--max-attempts 5]
  event publish --type <event.type> --key <idempotency-key> --data '<json>'
  dlq list [--endpoint <id>] [--event-type <type>] [--limit 50]
  dlq replay [--endpoint <id>] [--event-type <type>] [--delivery <id>] [--limit 100]
  verify-signature --secret <whsec_...> --header <sig-header> --body-file <path> [--max-skew 5m]`)
}

func apiConfig() (baseURL, token string) {
	baseURL = strings.TrimRight(os.Getenv("RELAYGRID_URL"), "/")
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}
	token = strings.TrimSpace(os.Getenv("RELAYGRID_TOKEN"))
	return baseURL, token
}

func doJSON(method, fullURL, token string, headers map[string]string, body any, out io.Writer) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, fullURL, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return err
	}
	var pretty bytes.Buffer
	if json.Indent(&pretty, respBody, "", "  ") == nil {
		_, _ = fmt.Fprintln(out, pretty.String())
	} else {
		_, _ = fmt.Fprintln(out, string(respBody))
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("request failed with HTTP %d", resp.StatusCode)
	}
	return nil
}

func cmdTenant(args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != "create" {
		return fmt.Errorf("usage: relayctl tenant create --name <name>")
	}
	fs := flag.NewFlagSet("tenant create", flag.ContinueOnError)
	name := fs.String("name", "", "tenant name")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if *name == "" {
		return fmt.Errorf("--name is required")
	}
	base, token := apiConfig()
	return doJSON(http.MethodPost, base+"/v1/tenants", token, nil, map[string]string{"name": *name}, out)
}

func cmdKey(args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != "create" {
		return fmt.Errorf("usage: relayctl key create --tenant <id> --scope <ingest|manage|read>")
	}
	fs := flag.NewFlagSet("key create", flag.ContinueOnError)
	tenant := fs.String("tenant", "", "tenant UUID")
	scope := fs.String("scope", "ingest", "key scope (ingest, manage, read)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if *tenant == "" {
		return fmt.Errorf("--tenant is required")
	}
	base, token := apiConfig()
	u := fmt.Sprintf("%s/v1/tenants/%s/keys", base, url.PathEscape(*tenant))
	return doJSON(http.MethodPost, u, token, nil, map[string]string{"scope": *scope}, out)
}

func cmdEndpoint(args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != "create" {
		return fmt.Errorf("usage: relayctl endpoint create --tenant <id> --url <url> --events <csv>")
	}
	fs := flag.NewFlagSet("endpoint create", flag.ContinueOnError)
	tenant := fs.String("tenant", "", "tenant UUID (optional when using manage tenant key)")
	epURL := fs.String("url", "", "destination webhook URL")
	events := fs.String("events", "", "comma-separated event type patterns")
	rps := fs.Int("rps", 50, "max requests per second")
	conc := fs.Int("concurrency", 10, "max concurrent dispatches")
	maxAttempts := fs.Int("max-attempts", 5, "max delivery attempts")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if *epURL == "" || *events == "" {
		return fmt.Errorf("--url and --events are required")
	}
	var eventTypes []string
	for _, e := range strings.Split(*events, ",") {
		e = strings.TrimSpace(e)
		if e != "" {
			eventTypes = append(eventTypes, e)
		}
	}
	payload := map[string]any{
		"url":             *epURL,
		"event_types":     eventTypes,
		"max_rps":         *rps,
		"max_concurrency": *conc,
		"max_attempts":    *maxAttempts,
	}
	if *tenant != "" {
		payload["tenant_id"] = *tenant
	}
	base, token := apiConfig()
	return doJSON(http.MethodPost, base+"/v1/endpoints", token, nil, payload, out)
}

func cmdEvent(args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != "publish" {
		return fmt.Errorf("usage: relayctl event publish --type <event.type> --key <idempotency-key> --data '<json>'")
	}
	fs := flag.NewFlagSet("event publish", flag.ContinueOnError)
	evType := fs.String("type", "", "event type")
	key := fs.String("key", "", "Idempotency-Key")
	data := fs.String("data", "{}", "JSON payload object")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if *evType == "" || *key == "" {
		return fmt.Errorf("--type and --key are required")
	}
	if !json.Valid([]byte(*data)) {
		return fmt.Errorf("--data must be valid JSON")
	}
	base, token := apiConfig()
	body := map[string]any{
		"event_type": *evType,
		"payload":    json.RawMessage(*data),
	}
	return doJSON(http.MethodPost, base+"/v1/events", token, map[string]string{"Idempotency-Key": *key}, body, out)
}

func cmdDLQ(args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: relayctl dlq <list|replay>")
	}
	base, token := apiConfig()
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("dlq list", flag.ContinueOnError)
		endpoint := fs.String("endpoint", "", "endpoint UUID")
		evType := fs.String("event-type", "", "event type filter")
		limit := fs.Int("limit", 50, "max items")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		q := url.Values{}
		if *endpoint != "" {
			q.Set("endpoint_id", *endpoint)
		}
		if *evType != "" {
			q.Set("event_type", *evType)
		}
		q.Set("limit", fmt.Sprintf("%d", *limit))
		return doJSON(http.MethodGet, base+"/v1/dlq?"+q.Encode(), token, nil, nil, out)
	case "replay":
		fs := flag.NewFlagSet("dlq replay", flag.ContinueOnError)
		delivery := fs.String("delivery", "", "single delivery UUID")
		endpoint := fs.String("endpoint", "", "endpoint UUID")
		evType := fs.String("event-type", "", "event type filter")
		limit := fs.Int("limit", 100, "max deliveries to replay")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		payload := map[string]any{"limit": *limit}
		if *delivery != "" {
			payload["delivery_id"] = *delivery
		}
		if *endpoint != "" {
			payload["endpoint_id"] = *endpoint
		}
		if *evType != "" {
			payload["event_type"] = *evType
		}
		return doJSON(http.MethodPost, base+"/v1/dlq/replay", token, nil, payload, out)
	default:
		return fmt.Errorf("unknown dlq subcommand %q", args[0])
	}
}

func cmdVerifySignature(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("verify-signature", flag.ContinueOnError)
	secret := fs.String("secret", "", "whsec_ signing secret")
	header := fs.String("header", "", "X-Relay-Signature header value")
	bodyFile := fs.String("body-file", "", "path to raw webhook payload file")
	maxSkew := fs.Duration("max-skew", crypto.DefaultMaxSkew, "maximum timestamp skew")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *secret == "" || *header == "" || *bodyFile == "" {
		return fmt.Errorf("--secret, --header, and --body-file are required")
	}
	raw, err := os.ReadFile(*bodyFile)
	if err != nil {
		return err
	}
	if err := crypto.VerifyWebhookSignature(*secret, *header, raw, time.Now(), *maxSkew); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(out, "signature valid"); err != nil {
		return err
	}
	return nil
}
