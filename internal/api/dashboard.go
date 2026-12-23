package api

import (
	"embed"
	"net/http"
)

//go:embed web
var web embed.FS

// dashboard adds the page and its two assets. They hold no data, so they need no
// token: the page asks for it and sends it to /v1.
func dashboard(mux *http.ServeMux) {
	for pattern, asset := range map[string]struct{ file, contentType string }{
		"GET /{$}":           {"web/dashboard.html", "text/html; charset=utf-8"},
		"GET /dashboard.js":  {"web/dashboard.js", "text/javascript; charset=utf-8"},
		"GET /dashboard.css": {"web/dashboard.css", "text/css; charset=utf-8"},
	} {
		body, err := web.ReadFile(asset.file)
		if err != nil {
			panic(err) // the file is compiled in
		}
		mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) {
			h := w.Header()
			h.Set("Content-Type", asset.contentType)
			h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; "+
				"img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("X-Frame-Options", "DENY")
			h.Set("Referrer-Policy", "no-referrer")
			h.Set("Cache-Control", "no-cache")
			w.Write(body)
		})
	}
}
