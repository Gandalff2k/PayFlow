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

// Upstreams maps a console path prefix ("payments" → /api/payments/…) to a service base URL.
type Upstreams map[string]string

func Routes(up Upstreams) (func(mux *http.ServeMux), error) {
	proxies := map[string]http.Handler{}
	for name, upstream := range up {
		h, err := proxy("/api/"+name, upstream)
		if err != nil {
			return nil, err
		}
		proxies["/api/"+name+"/"] = h
	}
	files, err := fs.Sub(static, "static")
	if err != nil {
		return nil, fmt.Errorf("static files: %w", err)
	}
	return func(mux *http.ServeMux) {
		for pattern, h := range proxies {
			mux.Handle(pattern, h)
		}
		mux.Handle("/", http.FileServerFS(files))
	}, nil
}

// proxy forwards /api/<name>/… to the service, except its /internal/ routes: those skip merchant
// scoping and are meant for other services only.
func proxy(prefix, upstream string) (http.Handler, error) {
	target, err := url.Parse(upstream)
	if err != nil {
		return nil, fmt.Errorf("upstream %q: %w", upstream, err)
	}
	rp := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.URL.Path = strings.TrimPrefix(r.In.URL.Path, prefix)
			r.Out.URL.RawPath = ""
			r.Out.Host = target.Host
		},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(strings.TrimPrefix(r.URL.Path, prefix), "/internal/") {
			http.NotFound(w, r)
			return
		}
		rp.ServeHTTP(w, r)
	}), nil
}
