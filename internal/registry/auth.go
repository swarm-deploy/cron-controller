package registry

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
)

type dockerConfig struct {
	// Auths contains inline credential entries indexed by endpoint.
	Auths map[string]struct {
		// Auth is a base64-encoded user and password pair.
		Auth string `json:"auth"`
	} `json:"auths"`
}

func loadCredentials(path string) (map[string]credential, error) {
	credentials := map[string]credential{}
	if path == "" {
		return credentials, nil
	}
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return credentials, nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return nil, reason("registry_credentials_unreadable")
	}
	file, err := os.Open(path) // #nosec G304 -- The operator selects this credential file.
	if err != nil {
		return nil, reason("registry_credentials_unreadable")
	}
	defer func() { _ = file.Close() }()
	body, err := io.ReadAll(io.LimitReader(file, documentLimit+1))
	if err != nil || len(body) > documentLimit {
		return nil, reason("registry_credentials_unreadable")
	}
	return parseCredentials(body)
}

func parseCredentials(body []byte) (map[string]credential, error) {
	cfg, err := decodeDocument[dockerConfig](body)
	if err != nil {
		return nil, reason("registry_credentials_malformed")
	}
	credentials := map[string]credential{}
	for key, value := range cfg.Auths {
		if value.Auth == "" {
			continue
		}
		host, auth, decodeErr := decodeCredential(key, value.Auth)
		if _, duplicate := credentials[host]; decodeErr != nil || duplicate {
			return nil, reason("registry_credentials_malformed")
		}
		credentials[host] = auth
	}
	return credentials, nil
}

func decodeCredential(key, encoded string) (string, credential, error) {
	if !strings.Contains(key, "://") {
		key = "https://" + key
	}
	target, err := url.Parse(key)
	if err != nil || target.Host == "" || target.User != nil || target.RawQuery != "" ||
		target.Fragment != "" || (target.Path != "" && target.Path != "/" && target.Path != "/v1/") {
		return "", credential{}, reason("registry_credentials_malformed")
	}
	decoded, err := base64.StdEncoding.Strict().DecodeString(encoded)
	user, password, ok := strings.Cut(string(decoded), ":")
	if err != nil || !ok || user == "" {
		return "", credential{}, reason("registry_credentials_malformed")
	}
	return authority(target.Host), credential{user, password}, nil
}

var challengeParameter = regexp.MustCompile(`^([a-zA-Z][a-zA-Z0-9_-]*)\s*=\s*("(?:[^"\\]|\\.)*"|[^\s,]+)`)

func challengeParameters(challenge string) (map[string]string, error) {
	scheme, remainder, ok := strings.Cut(strings.TrimSpace(challenge), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return nil, reason("registry_bearer_challenge_invalid")
	}
	params := map[string]string{}
	for remainder = strings.TrimSpace(remainder); remainder != ""; {
		field := challengeParameter.FindStringSubmatch(remainder)
		if field == nil {
			return nil, reason("registry_bearer_challenge_invalid")
		}
		key, value := strings.ToLower(field[1]), field[2]
		if _, exists := params[key]; exists {
			return nil, reason("registry_bearer_challenge_invalid")
		}
		if strings.HasPrefix(value, `"`) {
			unquoted, err := strconv.Unquote(value)
			if err != nil {
				return nil, reason("registry_bearer_challenge_invalid")
			}
			value = unquoted
		}
		params[key] = value
		remainder = strings.TrimSpace(remainder[len(field[0]):])
		if remainder != "" {
			if remainder[0] != ',' {
				return nil, reason("registry_bearer_challenge_invalid")
			}
			remainder = strings.TrimSpace(remainder[1:])
		}
	}
	return params, nil
}

func (s *session) bearer(ctx context.Context, challenge string) (string, error) {
	params, err := challengeParameters(challenge)
	if err != nil {
		return "", err
	}
	realm, err := url.Parse(params["realm"])
	if err != nil || realm.Scheme != "https" || realm.Host == "" || realm.User != nil || realm.Fragment != "" ||
		(!s.endpoint.allowAnyTokenHost && !s.endpoint.tokenHosts[authority(realm.Host)]) {
		return "", reason("registry_token_host_forbidden")
	}
	query := url.Values{"scope": {"repository:" + s.repo + ":pull"}}
	if service := params["service"]; service != "" {
		query.Set("service", service)
	}
	realm.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, realm.String(), http.NoBody)
	if err != nil {
		return "", reason("registry_token_request_invalid")
	}
	s.endpoint.basic(req)
	response, err := s.endpoint.client.Do(req)
	if err != nil {
		return "", requestError(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return "", reason("registry_token_unavailable")
	}
	return tokenFrom(response)
}

func tokenFrom(response *http.Response) (string, error) {
	body, err := readBody(response)
	if err != nil {
		return "", err
	}
	token, err := decodeDocument[struct {
		// Token is the standard registry token response field.
		Token string `json:"token"`
		// AccessToken is the alternate OAuth token response field.
		AccessToken string `json:"access_token"`
	}](body)
	if err != nil {
		return "", err
	}
	value := token.Token
	if value == "" {
		value = token.AccessToken
	}
	const maxToken = 16 << 10
	if value == "" || len(value) > maxToken || strings.ContainsAny(value, " \t\r\n") {
		return "", reason("registry_token_invalid")
	}
	return value, nil
}

func (e *endpoint) basic(req *http.Request) {
	if auth, ok := e.auth[authority(req.URL.Host)]; ok {
		req.SetBasicAuth(auth.user, auth.password)
	}
}
