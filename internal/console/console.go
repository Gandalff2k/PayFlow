// Package console serves the demo UI and proxies its API calls, so the browser talks to one
// origin and the services need no CORS.
package console

import (
	"embed"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
)

//go:embed static
var static embed.FS

type Upstreams struct {
	Payments string
	Ledger   string
}

func Routes(up Upstreams) (func(mux *http.ServeMux), error) {
	payments, err := proxy("/api/payments", up.Payments)
	if err != nil {
		return nil, err
	}
	ledger, err := proxy("/api/ledger", up.Ledger)
	if err != nil {
		return nil, err
	}
	files, err := fs.Sub(static, "static")
	if err != nil {
		return nil, fmt.Errorf("static files: %w", err)
	}
	return func(mux *http.ServeMux) {
		mux.Handle("/api/payments/", payments)
		mux.Handle("/api/ledger/", ledger)
		mux.Handle("/", http.FileServerFS(files))
	}, nil
}

func proxy(prefix, upstream string) (http.Handler, error) {
	target, err := url.Parse(upstream)
	if err != nil {
		return nil, fmt.Errorf("upstream %q: %w", upstream, err)
	}
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.URL.Path = strings.TrimPrefix(r.In.URL.Path, prefix)
			r.Out.URL.RawPath = ""
			r.Out.Host = target.Host
		},
	}, nil
}
