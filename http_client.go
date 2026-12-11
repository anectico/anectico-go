package anectico

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

func withoutRedirects(client *http.Client) *http.Client {
	clone := *client
	clone.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &clone
}

func validateBaseEndpoint(endpoint string) error {
	parsed, err := url.ParseRequestURI(endpoint)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil || strings.ContainsAny(endpoint, "?#") {
		return fmt.Errorf("endpoint must be an absolute http(s) URL without userinfo, query, or fragment")
	}
	return nil
}

func setSDKHeaders(header http.Header) {
	for name, value := range sdkHeaders() {
		header.Set(name, value)
	}
}

func redactKey(err error, key string) error {
	if key == "" || !strings.Contains(err.Error(), key) {
		return err
	}
	return errors.New(strings.ReplaceAll(err.Error(), key, "[redacted]"))
}
