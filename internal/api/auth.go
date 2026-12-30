package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"net/url"
)

// BasicAuth wraps h so every request must carry the given HTTP Basic
// credentials. Browsers prompt once and then resend the credentials on all
// same-origin requests, including the /api/v1/ws upgrade, so the SPA needs no
// changes. If password is empty, h is returned unwrapped.
func BasicAuth(user, password string, h http.Handler) http.Handler {
	if password == "" {
		return h
	}
	// Compare fixed-length digests so the comparison is constant-time
	// regardless of the submitted credential lengths.
	wantUser := sha256.Sum256([]byte(user))
	wantPass := sha256.Sum256([]byte(password))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		gotUser := sha256.Sum256([]byte(u))
		gotPass := sha256.Sum256([]byte(p))
		userOK := subtle.ConstantTimeCompare(gotUser[:], wantUser[:]) == 1
		passOK := subtle.ConstantTimeCompare(gotPass[:], wantPass[:]) == 1
		if !ok || !userOK || !passOK {
			w.Header().Set("WWW-Authenticate", `Basic realm="qbit-go", charset="UTF-8"`)
			apiError(w, http.StatusUnauthorized, "authentication required", "unauthorized")
			return
		}
		h.ServeHTTP(w, r)
	})
}

// sameOrigin reports whether a WebSocket upgrade comes from the page served by
// this host. Without this check, any website could open a socket to the API
// using the browser's cached Basic credentials (cross-site WebSocket hijacking).
// Requests with no Origin header (non-browser clients) are allowed.
func sameOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	return u.Host == r.Host
}
