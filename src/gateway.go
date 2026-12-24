package main

import (
	"net/http"
	"net/http/httputil"
	"net/url"
)

func (a *app) gateway(mux *http.ServeMux) {
	backends := map[string]string{
		"POST /api/cart/reserve": a.inventoryURL, "POST /api/eval/setup": a.inventoryURL,
		"POST /api/checkout": a.checkoutURL, "POST /api/payments/webhook": a.checkoutURL, "GET /api/orders/{id}": a.checkoutURL,
		"GET /api/stores/{storeId}/products": env("CATALOG_URL", "http://catalog:8080"),
		"GET /api/stores/{storeId}/restock":  env("CATALOG_URL", "http://catalog:8080"),
		"POST /api/cart/reserve-nearest":     a.inventoryURL,
	}
	proxies := map[string]*httputil.ReverseProxy{}
	for route, address := range backends {
		if proxies[address] == nil {
			target, err := url.Parse(address)
			if err != nil {
				panic(err)
			}
			proxy := &httputil.ReverseProxy{
				Transport: client.Transport,
				Rewrite: func(r *httputil.ProxyRequest) {
					r.SetURL(target)
					r.SetXForwarded()
					r.Out.Header.Del("X-Service-Token")
				},
				ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
					a.unavailable(w, r, "upstream_unavailable", err)
				},
				ModifyResponse: func(r *http.Response) error {
					r.Header.Del("X-Correlation-ID")
					return nil
				},
			}
			proxies[address] = proxy
		}
		mux.Handle(route, proxies[address])
		for _, code := range []string{"200", "201", "202", "400", "401", "404", "409", "429", "502", "503", "504"} {
			requests.WithLabelValues(a.role, route, code)
		}
	}
}
