package main

import (
	"crypto/tls"
	"io"
	"log"
	"net/http"
	"strings"

	"distributeddb/pkg/config"
	"distributeddb/pkg/logger"
)

var cfg config.GatewayConfig
var httpClient = &http.Client{
	Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	},
}

func main() {
	cfg = config.LoadGatewayConfig()

	mux := http.NewServeMux()

	// API routes - require client token
	mux.HandleFunc("/api/", corsMiddleware(clientAuth(proxyHandler)))

	// Static frontend
	mux.Handle("/", http.FileServer(http.Dir("web")))

	logger.Info("GATEWAY", "listening on %s → master %s", cfg.ListenAddr, cfg.MasterURL)

	// FIX #9: If TLS is configured, run HTTPS and redirect HTTP → HTTPS
	if cfg.TLSCertFile != "" && cfg.TLSKeyFile != "" {
		// HTTP redirect goroutine: port 80 → HTTPS (FIX #9)
		go func() {
			redirectMux := http.NewServeMux()
			redirectMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
				httpsHost := r.Host
				if colonIdx := strings.LastIndex(r.Host, ":"); colonIdx != -1 {
					httpsHost = r.Host[:colonIdx] + cfg.ListenAddr[strings.LastIndex(cfg.ListenAddr, ":"):]
				}
				target := "https://" + httpsHost + r.URL.RequestURI()
				http.Redirect(w, r, target, http.StatusMovedPermanently)
			})
			logger.Info("GATEWAY", "HTTP→HTTPS redirect listening on :80")
			if err := http.ListenAndServe(":80", redirectMux); err != nil {
				logger.Error("GATEWAY", "HTTP redirect server: %v", err)
			}
		}()

		logger.Info("GATEWAY", "HTTPS enabled — cert=%s key=%s", cfg.TLSCertFile, cfg.TLSKeyFile)
		log.Fatal(http.ListenAndServeTLS(cfg.ListenAddr, cfg.TLSCertFile, cfg.TLSKeyFile, mux))
	}

	// No TLS — plain HTTP (development only)
	logger.Info("GATEWAY", "WARNING: running without TLS — set TLS_CERT_FILE and TLS_KEY_FILE for HTTPS")
	log.Fatal(http.ListenAndServe(cfg.ListenAddr, mux))
}

func corsMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Client-Token")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next(w, r)
	}
}

func clientAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Client-Token") != cfg.ClientAPIKey {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func proxyHandler(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api")
	targetURL := strings.TrimRight(cfg.MasterURL, "/") + path
	if r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}

	req, err := http.NewRequest(r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, "failed to build request", http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Token", cfg.MasterAPIToken)

	logger.Event("GATEWAY", "PROXY", "%s %s → %s", r.Method, r.URL.Path, targetURL)

	resp, err := httpClient.Do(req)
	if err != nil {
		logger.Error("GATEWAY", "backend error: %v", err)
		http.Error(w, "backend unavailable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for name, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(name, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}
