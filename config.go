package anectico

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	apimetric "go.opentelemetry.io/otel/metric"
	apitrace "go.opentelemetry.io/otel/trace"
)

var errNilProvider = errors.New("provider must not be nil")

type LogLevel string

const (
	LogLevelDebug LogLevel = "debug"
	LogLevelInfo  LogLevel = "info"
	LogLevelWarn  LogLevel = "warn"
	LogLevelError LogLevel = "error"
	LogLevelOff   LogLevel = "off"
)

type Option func(*config) error

const (
	defaultTracesSampleRate = 0.1
	defaultErrorsSampleRate = 1.0
	defaultFlushInterval    = 5 * time.Second
	defaultBatchSize        = 512
	defaultMaxQueueSize     = 2048
	defaultExportTimeout    = 30 * time.Second
	defaultRetryInitial     = time.Second
	defaultRetryMax         = 3 * time.Second
	defaultStackFrames      = 50
	managedRegion           = "eu"
)

type config struct {
	apiKey        string
	captureAPIKey string
	flagsAPIKey   string
	endpoint      string

	serviceName string
	release     string
	environment string

	tracesSampleRate float64
	errorsSampleRate float64

	logLevel LogLevel
	logger   *slog.Logger

	httpClient         *http.Client
	flushInterval      time.Duration
	resourceAttributes map[string]string

	onEventOutcome  func(EventOutcome)
	onDeliveryError func(DeliveryError)

	tracerProvider apitrace.TracerProvider
	meterProvider  apimetric.MeterProvider

	isCrawler     func(CrawlerRequest) bool
	clientAddress func(*http.Request) string

	batchSize        int
	maxQueueSize     int
	exportTimeout    time.Duration
	retryInitial     time.Duration
	retryMax         time.Duration
	retryEnabled     bool
	analyticsFlushAt int
	stackFrames      int
}

func WithAPIKey(key string) Option {
	return func(c *config) error { c.apiKey = strings.TrimSpace(key); return nil }
}

func WithCaptureAPIKey(key string) Option {
	return func(c *config) error { c.captureAPIKey = strings.TrimSpace(key); return nil }
}

func WithFlagsAPIKey(key string) Option {
	return func(c *config) error { c.flagsAPIKey = strings.TrimSpace(key); return nil }
}

func WithEndpoint(endpoint string) Option {
	return func(c *config) error { c.endpoint = strings.TrimSpace(endpoint); return nil }
}

func WithServiceName(name string) Option {
	return func(c *config) error { c.serviceName = strings.TrimSpace(name); return nil }
}

func WithRelease(release string) Option {
	return func(c *config) error { c.release = strings.TrimSpace(release); return nil }
}

func WithEnvironment(environment string) Option {
	return func(c *config) error { c.environment = strings.TrimSpace(environment); return nil }
}

func WithTracesSampleRate(rate float64) Option {
	return func(c *config) error {
		if !validRate(rate) {
			return fmt.Errorf("traces sample rate must be between 0 and 1, got %v", rate)
		}
		c.tracesSampleRate = rate
		return nil
	}
}

func WithErrorsSampleRate(rate float64) Option {
	return func(c *config) error {
		if !validRate(rate) {
			return fmt.Errorf("errors sample rate must be between 0 and 1, got %v", rate)
		}
		c.errorsSampleRate = rate
		return nil
	}
}

func WithLogLevel(level LogLevel) Option {
	return func(c *config) error {
		if !validLogLevel(level) {
			return fmt.Errorf("log level must be debug, info, warn, error or off, got %q", level)
		}
		c.logLevel = level
		return nil
	}
}

func WithDiagnosticLogger(logger *slog.Logger) Option {
	return func(c *config) error {
		if logger == nil {
			return errors.New("logger must not be nil")
		}
		c.logger = logger
		return nil
	}
}

func WithHTTPClient(client *http.Client) Option {
	return func(c *config) error {
		if client == nil {
			return errors.New("HTTP client must not be nil")
		}
		c.httpClient = client
		return nil
	}
}

func WithFlushInterval(interval time.Duration) Option {
	return func(c *config) error {
		if interval <= 0 {
			return fmt.Errorf("flush interval must be positive, got %v", interval)
		}
		c.flushInterval = interval
		return nil
	}
}

func WithResourceAttributes(attributes map[string]string) Option {
	return func(c *config) error {
		if c.resourceAttributes == nil {
			c.resourceAttributes = map[string]string{}
		}
		maps.Copy(c.resourceAttributes, attributes)
		return nil
	}
}

func WithEventOutcomeHandler(handler func(EventOutcome)) Option {
	return func(c *config) error { c.onEventOutcome = handler; return nil }
}

func WithDeliveryErrorHandler(handler func(DeliveryError)) Option {
	return func(c *config) error { c.onDeliveryError = handler; return nil }
}

func WithCrawlerDetector(isCrawler func(CrawlerRequest) bool) Option {
	return func(c *config) error { c.isCrawler = isCrawler; return nil }
}

func WithClientAddress(clientAddress func(*http.Request) string) Option {
	return func(c *config) error { c.clientAddress = clientAddress; return nil }
}

func newConfig(opts []Option) (*config, error) {
	c := &config{
		apiKey:           os.Getenv("ANECTICO_INGEST_KEY"),
		captureAPIKey:    os.Getenv("ANECTICO_CAPTURE_API_KEY"),
		flagsAPIKey:      os.Getenv("ANECTICO_FLAGS_API_KEY"),
		endpoint:         os.Getenv("ANECTICO_INGEST_URL"),
		serviceName:      os.Getenv("OTEL_SERVICE_NAME"),
		release:          os.Getenv("ANECTICO_RELEASE"),
		environment:      os.Getenv("ANECTICO_ENVIRONMENT"),
		tracesSampleRate: defaultTracesSampleRate,
		errorsSampleRate: defaultErrorsSampleRate,
		logLevel:         LogLevelWarn,
		flushInterval:    defaultFlushInterval,
		batchSize:        defaultBatchSize,
		maxQueueSize:     defaultMaxQueueSize,
		exportTimeout:    defaultExportTimeout,
		retryInitial:     defaultRetryInitial,
		retryMax:         defaultRetryMax,
		retryEnabled:     true,
		analyticsFlushAt: defaultAnalyticsFlushAt,
		stackFrames:      defaultStackFrames,
	}
	if level := strings.ToLower(strings.TrimSpace(os.Getenv("ANECTICO_LOG_LEVEL"))); level != "" {
		if !validLogLevel(LogLevel(level)) {
			return nil, fmt.Errorf("%w: ANECTICO_LOG_LEVEL must be debug, info, warn, error or off", ErrInvalidConfig)
		}
		c.logLevel = LogLevel(level)
	}
	attributes, err := parseResourceAttributes(os.Getenv("OTEL_RESOURCE_ATTRIBUTES"))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	c.resourceAttributes = attributes
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(c); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
	}
	if err := c.resolve(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	return c, nil
}

func (c *config) resolve() error {
	if c.apiKey == "" && c.captureAPIKey == "" && c.flagsAPIKey == "" && c.tracerProvider == nil && c.meterProvider == nil {
		return errors.New("set at least one key: WithAPIKey, WithCaptureAPIKey or WithFlagsAPIKey (or ANECTICO_INGEST_KEY, ANECTICO_CAPTURE_API_KEY, ANECTICO_FLAGS_API_KEY)")
	}
	keys := []struct{ name, value string }{
		{"API key", c.apiKey}, {"capture API key", c.captureAPIKey}, {"flags API key", c.flagsAPIKey},
	}
	region := ""
	for _, key := range keys {
		if key.value == "" {
			continue
		}
		keyRegion, err := keyRegion(key.value)
		if err != nil {
			return fmt.Errorf("%s: %w", key.name, err)
		}
		if region != "" && keyRegion != region && c.endpoint == "" {
			return errors.New("the keys name different regions; use keys from one region")
		}
		region = keyRegion
	}
	if c.apiKey != "" && c.apiKey == c.captureAPIKey {
		return errors.New("the capture API key must differ from the API key")
	}
	if c.endpoint == "" && region != "" {
		c.endpoint = regionEndpoint(region)
	}
	if c.endpoint == "" {
		c.endpoint = regionEndpoint(managedRegion)
	}
	c.endpoint = strings.TrimRight(c.endpoint, "/")
	if err := validateEndpoint(c.endpoint); err != nil {
		return err
	}
	if (c.apiKey != "" || c.tracerProvider != nil || c.meterProvider != nil) && c.serviceName == "" {
		return errors.New("a service name is required with an API key (WithServiceName or OTEL_SERVICE_NAME)")
	}
	if c.logger == nil {
		c.logger = slog.Default()
	}
	return nil
}

func keyRegion(key string) (string, error) {
	rest, ok := strings.CutPrefix(key, "an_")
	if !ok {
		return "", errors.New("must start with an_")
	}
	region, _, ok := strings.Cut(rest, "_")
	if !ok || region == "" || strings.IndexFunc(region, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9')
	}) >= 0 {
		return "", errors.New("must have the form an_<region>_<secret>")
	}
	return region, nil
}

func regionEndpoint(region string) string {
	if region == managedRegion {
		return "https://ingest.anectico.com"
	}
	return "https://ingest." + region + ".anectico.com"
}

func validateEndpoint(endpoint string) error {
	parsed, err := url.Parse(endpoint)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" ||
		strings.ContainsAny(endpoint, "\\ \t\r\n#") {
		return errors.New("endpoint must be an absolute http(s) URL without credentials, query or fragment")
	}
	return nil
}

func validRate(rate float64) bool {
	return !math.IsNaN(rate) && rate >= 0 && rate <= 1
}

func validLogLevel(level LogLevel) bool {
	switch level {
	case LogLevelDebug, LogLevelInfo, LogLevelWarn, LogLevelError, LogLevelOff:
		return true
	default:
		return false
	}
}

func (c *config) slogLevel() slog.Level {
	switch c.logLevel {
	case LogLevelDebug:
		return slog.LevelDebug
	case LogLevelInfo:
		return slog.LevelInfo
	case LogLevelError:
		return slog.LevelError
	default:
		return slog.LevelWarn
	}
}

func parseResourceAttributes(value string) (map[string]string, error) {
	attributes := map[string]string{}
	if strings.TrimSpace(value) == "" {
		return attributes, nil
	}
	for pair := range strings.SplitSeq(value, ",") {
		key, val, ok := strings.Cut(strings.TrimSpace(pair), "=")
		key = strings.TrimSpace(key)
		if !ok || key == "" {
			return nil, fmt.Errorf("OTEL_RESOURCE_ATTRIBUTES has an entry without key=value: %q", pair)
		}
		decoded, err := url.PathUnescape(strings.TrimSpace(val))
		if err != nil {
			return nil, fmt.Errorf("OTEL_RESOURCE_ATTRIBUTES value for %q is not percent-encoded correctly", key)
		}
		attributes[key] = decoded
	}
	return attributes, nil
}
