package adapter

import (
	"strings"

	"github.com/abcdlsj/ryn"
)

// ClassifyUpstreamError inspects an adapter or provider error message and returns
// ErrAuthOrUpstream when it indicates authentication, billing, quota, rate-limit,
// or upstream connectivity failure, and ErrProtocolError otherwise.
func ClassifyUpstreamError(msg string) ryn.ErrorCode {
	lower := strings.ToLower(strings.TrimSpace(msg))
	if lower == "" {
		return ryn.ErrProtocolError
	}
	authOrUpstreamNeedles := []string{
		"not logged in",
		"please run /login",
		"unauthorized",
		"unauthenticated",
		"authentication",
		"invalid api key",
		"missing environment variable",
		"api_key",
		"api key",
		"insufficient balance",
		"insufficient_balance",
		"quota",
		"额度",
		"billing",
		"rate limit",
		"rate_limit",
		"too many requests",
		"overloaded",
		"service unavailable",
		"bad gateway",
		"gateway timeout",
		"econnrefused",
		"connection refused",
		"econnreset",
		"connection reset",
		"connection error",
		"und_err_socket",
		"und_err_connect_timeout",
		"und_err_body_timeout",
		"und_err_headers_timeout",
		"connect timeout",
		"request timed out",
		"other side closed",
		"socket hang up",
		"enotfound",
		"eai_again",
		"fetch failed",
		"network error",
		"etimedout",
		"epipe",
		"high demand",
		"tls handshake timeout",
		"i/o timeout",
		"context deadline exceeded",
		"no such host",
		"broken pipe",
		"request failed:",
		": eof",
		"401",
		"402",
		"403",
		"429",
		"500",
		"502",
		"503",
		"504",
	}
	for _, needle := range authOrUpstreamNeedles {
		if strings.Contains(lower, needle) {
			return ryn.ErrAuthOrUpstream
		}
	}
	return ryn.ErrProtocolError
}
