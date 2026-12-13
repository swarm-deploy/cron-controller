package artifacts

import (
	"net/url"
	"regexp"
	"strings"
)

var (
	secretValue = regexp.MustCompile(
		`(?i)(x-amz-(signature|credential|security-token)|x-goog-(signature|credential)|` +
			`awsaccesskeyid|[?&]sig|\bsignature)\s*=` +
			`|\b(authorization|password|passwd|secret|access[_-]?token|api[_-]?key)\s*[:=]` +
			`|\b(bearer|basic)\s+[a-z0-9+/_.=-]+` +
			`|-----BEGIN [A-Z ]*PRIVATE KEY-----` +
			`|\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b` +
			`|[a-z][a-z0-9+.-]*://[^/\s@]+@` +
			`|\b(?:AKIA|ASIA)[A-Z0-9]{16}\b|\b(?:gh[pousr]_|github_pat_|xox[baprs]-|sk-)[A-Za-z0-9_-]{10,}\b`)
	secretKey = regexp.MustCompile(
		`(?i)(^|[. _-])(authorization|password|passwd|secret|secret[ _-]?key|token|credential[s]?|` +
			`private[ _-]?key|api[ _-]?key|access[ _-]?key|awsaccesskeyid|signature)([. _-]|$)`)
	compactSecretKey = regexp.MustCompile(
		`(?i)(?:accessToken|refreshToken|authToken|clientSecret|clientPassword|` +
			`proxyAuthorization|apiKey|privateKey|accessKeyId|x-amz-security-token)$`)
	logSecret = regexp.MustCompile(
		`(?i)(password|passwd|secret|access[_-]?token|api[_-]?key|authorization)\s*["']?\s*[:=]`)
	urlUserinfo = regexp.MustCompile(`([a-z][a-z0-9+.-]*://)[^/\s@]+@`)
)

const maxSafeErrorLen = 512

// Sensitive reports whether text resembles a credential or a signed URL.
func Sensitive(text string) bool {
	if sensitiveText(text) {
		return true
	}
	if strings.Contains(text, "%") {
		if decoded, err := url.PathUnescape(text); err == nil && decoded != text {
			return sensitiveText(decoded)
		}
	}
	return false
}

func sensitiveText(text string) bool {
	lower := strings.ToLower(text)
	return secretValue.MatchString(text) || strings.Contains(lower, "accountkey=") ||
		strings.Contains(lower, "sharedaccesssignature=")
}

// SensitiveKey reports whether a field name denotes a credential.
func SensitiveKey(key string) bool {
	return secretKey.MatchString(key) || compactSecretKey.MatchString(key)
}

// RedactLog hides lines that contain recognizable sensitive values or assignments.
func RedactLog(text string) string {
	if Sensitive(text) || logSecret.MatchString(text) {
		return "[redacted]"
	}
	return text
}

// SafeError formats an error message for structured logs without leaking embedded credentials.
func SafeError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(err.Error())
	msg = urlUserinfo.ReplaceAllString(msg, "${1}")
	if Sensitive(msg) || logSecret.MatchString(msg) {
		return "[redacted]"
	}
	if len(msg) > maxSafeErrorLen {
		return msg[:maxSafeErrorLen-3] + "..."
	}
	return msg
}
