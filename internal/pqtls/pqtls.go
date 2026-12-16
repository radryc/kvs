// Package pqtls applies the shared STRATA_TLS_PQC policy to KVS TLS configs.
package pqtls

import (
	"crypto/tls"
	"fmt"
	"os"
	"strings"
)

// Policy returns off, preferred, or required. An explicit STRATA_TLS_PQC
// wins; otherwise a TLS-enabled STRATA_TLS_MODE defaults to preferred and
// legacy TLS keeps its pre-PQC behaviour.
func Policy() string {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv("STRATA_TLS_PQC")))
	if raw != "" {
		return raw
	}
	mode := strings.ToLower(strings.TrimSpace(os.Getenv("STRATA_TLS_MODE")))
	if mode == "" || mode == "off" {
		return "off"
	}
	return "preferred"
}

// Apply raises cfg to TLS 1.3 and installs hybrid PQ key-exchange preferences.
func Apply(cfg *tls.Config) (*tls.Config, error) {
	if cfg == nil {
		return nil, nil
	}
	switch Policy() {
	case "off":
		return cfg, nil
	case "preferred":
		cfg.MinVersion = tls.VersionTLS13
		cfg.CurvePreferences = []tls.CurveID{
			tls.X25519MLKEM768,
			tls.SecP256r1MLKEM768,
			tls.SecP384r1MLKEM1024,
			tls.X25519,
			tls.CurveP256,
		}
	case "required":
		cfg.MinVersion = tls.VersionTLS13
		cfg.CurvePreferences = []tls.CurveID{
			tls.X25519MLKEM768,
			tls.SecP256r1MLKEM768,
			tls.SecP384r1MLKEM1024,
		}
	default:
		return nil, fmt.Errorf("pqtls: invalid STRATA_TLS_PQC %q (want off, preferred or required)", Policy())
	}
	return cfg, nil
}
