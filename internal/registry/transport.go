package registry

import (
	"context"
	"crypto/x509"
	"net"
	"net/netip"
	"os"
	"strconv"

	"github.com/swarm-deploy/cron-controller/internal/config"
)

type guardedDialer struct {
	resolve func(context.Context, string, string) ([]netip.Addr, error)
	connect func(context.Context, string, string) (net.Conn, error)
	allowed []netip.Prefix
}

func transportPolicy(cfg config.Registry) (*x509.CertPool, guardedDialer, error) {
	roots, err := x509.SystemCertPool()
	if err != nil {
		return nil, guardedDialer{}, reason("registry_ca_unavailable")
	}
	if cfg.CAFile != "" {
		data, readErr := os.ReadFile(cfg.CAFile) // #nosec G304 -- The operator selects this CA bundle.
		if readErr != nil || !roots.AppendCertsFromPEM(data) {
			return nil, guardedDialer{}, reason("registry_ca_invalid")
		}
	}
	guard := guardedDialer{resolve: net.DefaultResolver.LookupNetIP, connect: (&net.Dialer{}).DialContext}
	for _, value := range cfg.AllowedCIDRs {
		prefix, parseErr := netip.ParsePrefix(value)
		if parseErr != nil {
			return nil, guardedDialer{}, reason("registry_cidr_invalid")
		}
		guard.allowed = append(guard.allowed, prefix)
	}
	return roots, guard, nil
}

func (g guardedDialer) dial(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, reason("registry_address_invalid")
	}
	addresses, err := g.resolve(ctx, "ip", host)
	if err != nil {
		return nil, reason("registry_dns_failed")
	}
	result := reason("registry_address_blocked")
	for _, resolved := range addresses {
		ip := resolved.Unmap()
		if !g.permits(ip) {
			continue
		}
		// Supply the vetted IP directly. HTTP still uses the original authority for TLS verification.
		conn, dialErr := g.connect(ctx, network, net.JoinHostPort(ip.String(), port))
		if dialErr == nil {
			return conn, nil
		}
		result = reason("registry_connect_failed")
	}
	return nil, result
}

var reserved = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

var globalV6 = netip.MustParsePrefix("2000::/3")

func (g guardedDialer) permits(ip netip.Addr) bool {
	for _, prefix := range g.allowed {
		if prefix.Contains(ip) {
			return true
		}
	}
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || (ip.Is6() && !globalV6.Contains(ip)) {
		return false
	}
	for _, prefix := range reserved {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

func joinAuthority(name, port string) string {
	if number, err := strconv.ParseUint(port, 10, 16); err == nil {
		port = strconv.FormatUint(number, 10)
	}
	return net.JoinHostPort(name, port)
}
