package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/mohamed2ze/RelayGrid/internal/crypto"
)

const maxSecretFileBytes = 8192

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		message := redactString(err.Error(), os.Getenv("RELAYGRID_TOKEN"), os.Getenv("RELAYGRID_SIGNING_SECRET"))
		fmt.Fprintf(os.Stderr, "relayctl error: %s\n", message)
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
  RELAYGRID_URL              API base URL (default: http://localhost:8080; HTTPS required except loopback)
  RELAYGRID_TOKEN            Bearer API key or admin token
  RELAYGRID_SIGNING_SECRET   Default signing secret for verify-signature

Commands:
  tenant create --name <name>
  key create --tenant <id> --scope <ingest|manage|read>
  endpoint create --tenant <id> --url <url> --events <csv> [--rps 50] [--concurrency 10] [--max-attempts 5]
  event publish --type <event.type> --key <idempotency-key> --data '<json>'
  dlq list [--endpoint <id>] [--event-type <type>] [--limit 50]
  dlq replay [--endpoint <id>] [--event-type <type>] [--delivery <id>] [--limit 100]
  verify-signature [--secret <whsec_...> | --secret-file <path|-> | --secret-stdin]
                   --header <sig-header> --body-file <path> [--max-skew 5m]`)
}

func apiConfig() (baseURL, token string, err error) {
	baseURL = strings.TrimRight(strings.TrimSpace(os.Getenv("RELAYGRID_URL")), "/")
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}
	if err := validateAPIBaseURL(baseURL); err != nil {
		return "", "", err
	}
	token = strings.TrimSpace(os.Getenv("RELAYGRID_TOKEN"))
	return baseURL, token, nil
}

func validateAPIBaseURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return errors.New("RELAYGRID_URL must be a valid absolute URL")
	}
	if u.User != nil {
		return errors.New("RELAYGRID_URL must not contain embedded credentials")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return errors.New("RELAYGRID_URL must not contain a query or fragment")
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
		return nil
	case "http":
		if isLoopbackHost(u.Hostname()) {
			return nil
		}
		return errors.New("RELAYGRID_URL must use HTTPS for non-loopback hosts")
	default:
		return errors.New("RELAYGRID_URL scheme must be http or https")
	}
}

func isLoopbackHost(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func redactString(value string, secrets ...string) string {
	out := value
	for _, secret := range secrets {
		secret = strings.TrimSpace(secret)
		if len(secret) < 4 {
			continue
		}
		out = strings.ReplaceAll(out, secret, "[REDACTED]")
	}
	return out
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
		return errors.New(redactString(err.Error(), token))
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return errors.New(redactString(err.Error(), token))
	}
	var pretty bytes.Buffer
	if json.Indent(&pretty, respBody, "", "  ") == nil {
		_, _ = fmt.Fprintln(out, redactString(pretty.String(), token))
	} else {
		_, _ = fmt.Fprintln(out, redactString(string(respBody), token))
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
	base, token, err := apiConfig()
	if err != nil {
		return err
	}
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
	base, token, err := apiConfig()
	if err != nil {
		return err
	}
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
	base, token, err := apiConfig()
	if err != nil {
		return err
	}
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
	base, token, err := apiConfig()
	if err != nil {
		return err
	}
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
	base, token, err := apiConfig()
	if err != nil {
		return err
	}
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
	secret := fs.String("secret", "", "whsec_ signing secret (prefer --secret-file, env, or stdin)")
	secretFile := fs.String("secret-file", "", "path to file containing signing secret (use - for stdin)")
	secretStdin := fs.Bool("secret-stdin", false, "read signing secret from stdin")
	header := fs.String("header", "", "X-Relay-Signature header value")
	bodyFile := fs.String("body-file", "", "path to raw webhook payload file")
	maxSkew := fs.Duration("max-skew", crypto.DefaultMaxSkew, "maximum timestamp skew")
	if err := fs.Parse(args); err != nil {
		return err
	}
	set := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	resolvedSecret, err := resolveSigningSecret(*secret, *secretFile, *secretStdin, set, os.Stdin)
	if err != nil {
		return err
	}
	if *header == "" || *bodyFile == "" {
		return errors.New("--header and --body-file are required")
	}
	raw, err := os.ReadFile(*bodyFile)
	if err != nil {
		return err
	}
	if err := crypto.VerifyWebhookSignature(resolvedSecret, *header, raw, time.Now(), *maxSkew); err != nil {
		return errors.New(redactString(err.Error(), resolvedSecret))
	}
	if _, err := fmt.Fprintln(out, "signature valid"); err != nil {
		return err
	}
	return nil
}

func resolveSigningSecret(flagSecret, secretFile string, secretStdin bool, set map[string]bool, stdin io.Reader) (string, error) {
	secret := strings.TrimSpace(flagSecret)
	filePath := strings.TrimSpace(secretFile)
	explicit := 0
	if set["secret"] && secret != "" {
		explicit++
	}
	if set["secret-file"] && filePath != "" {
		explicit++
	}
	if set["secret-stdin"] && secretStdin {
		explicit++
	}
	if explicit > 1 {
		return "", errors.New("specify only one of --secret, --secret-file, or --secret-stdin")
	}

	var raw []byte
	var err error
	switch {
	case explicit == 1 && secret != "":
		return secret, nil
	case explicit == 1 && filePath != "":
		if filePath == "-" {
			raw, err = readLimitedSecret(stdin, "stdin")
		} else {
			raw, err = readLimitedSecretFile(filePath)
		}
		if err != nil {
			return "", err
		}
	case explicit == 1 && secretStdin:
		raw, err = readLimitedSecret(stdin, "stdin")
		if err != nil {
			return "", err
		}
	default:
		envSecret := strings.TrimSpace(os.Getenv("RELAYGRID_SIGNING_SECRET"))
		if envSecret == "" {
			return "", errors.New("signing secret is required via --secret-file, --secret-stdin, RELAYGRID_SIGNING_SECRET, or --secret")
		}
		return envSecret, nil
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return "", errors.New("signing secret source was empty")
	}
	return trimmed, nil
}

func readLimitedSecretFile(path string) ([]byte, error) {
	//nolint:gosec // --secret-file intentionally reads a caller-supplied path; contents are capped.
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read secret file: %w", err)
	}
	defer func() { _ = f.Close() }()
	return readLimitedSecret(f, "secret file")
}

func readLimitedSecret(r io.Reader, label string) ([]byte, error) {
	if r == nil {
		return nil, fmt.Errorf("%s is unavailable", label)
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxSecretFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", label, err)
	}
	if len(raw) > maxSecretFileBytes {
		return nil, fmt.Errorf("%s exceeds %d bytes", label, maxSecretFileBytes)
	}
	return raw, nil
}
