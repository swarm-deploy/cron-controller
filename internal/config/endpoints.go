package config

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
)

func (g GRPC) validate() error {
	tls := g.TLS
	if strings.TrimSpace(g.Listen) == "" {
		if tls.Enabled() {
			return errors.New("grpc.tls requires grpc.listen")
		}
		return nil
	}
	if !tls.Enabled() {
		return nil
	}
	if !validDNSName(tls.ClientDNSName) {
		return errors.New("a valid grpc.tls.clientDNSName is required")
	}
	files := []struct{ field, path string }{
		{"grpc.tls.certFile", tls.CertFile}, {"grpc.tls.keyFile", tls.KeyFile},
		{"grpc.tls.clientCAFile", tls.ClientCAFile},
	}
	for _, file := range files {
		if err := readable(file.path); err != nil {
			return fmt.Errorf("%s: %w", file.field, err)
		}
	}
	return nil
}

func readable(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("expected a regular file")
	}
	file, err := os.Open(path) // #nosec G304 -- These files are selected by operator configuration.
	if err != nil {
		return fmt.Errorf("open file: %w", err)
	}
	return file.Close()
}

func (r Registry) validate() error {
	if !validAuthority(r.Host) || (r.APIHost != "" && !validAuthority(r.APIHost)) {
		return errors.New("host and apiHost must be valid host authorities")
	}
	for _, host := range r.TokenHosts {
		if !validAuthority(host) {
			return errors.New("tokenHosts must contain valid host authorities")
		}
	}
	for _, cidr := range r.AllowedCIDRs {
		if _, err := netip.ParsePrefix(cidr); err != nil {
			return fmt.Errorf("invalid allowedCIDRs entry: %w", err)
		}
	}
	if r.CAFile != "" {
		if err := readable(r.CAFile); err != nil {
			return fmt.Errorf("caFile: %w", err)
		}
	}

	return nil
}

func validAuthority(authority string) bool {
	endpoint, err := url.Parse("https://" + authority)
	if err != nil || endpoint.Host != authority || strings.ContainsAny(authority, "?#/@\\") {
		return false
	}
	host, port := endpoint.Hostname(), endpoint.Port()
	if port != "" || strings.HasSuffix(authority, ":") {
		number, parseErr := strconv.ParseUint(port, 10, 16)
		if parseErr != nil || number == 0 {
			return false
		}
	}
	bracketed := strings.HasPrefix(authority, "[")
	if address, parseErr := netip.ParseAddr(host); parseErr == nil {
		return address.Zone() == "" && address.Is6() == bracketed
	}
	return !bracketed && validDNSName(strings.TrimSuffix(host, "."))
}

func validDNSName(host string) bool {
	const maxHostnameLength = 253
	const maxLabelLength = 63
	if len(host) > maxHostnameLength {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if label == "" || len(label) > maxLabelLength || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, char := range label {
			valid := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' ||
				char >= '0' && char <= '9' || char == '-'
			if !valid {
				return false
			}
		}
	}
	return true
}
