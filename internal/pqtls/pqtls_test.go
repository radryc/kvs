package pqtls

import (
	"crypto/tls"
	"testing"
)

func TestApplyPolicies(t *testing.T) {
	t.Setenv("STRATA_TLS_MODE", "required")
	t.Setenv("STRATA_TLS_PQC", "required")
	cfg, err := Apply(&tls.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("MinVersion = %x", cfg.MinVersion)
	}
	if len(cfg.CurvePreferences) == 0 || cfg.CurvePreferences[0] != tls.X25519MLKEM768 {
		t.Fatalf("curves = %v", cfg.CurvePreferences)
	}

	t.Setenv("STRATA_TLS_PQC", "off")
	legacy, err := Apply(&tls.Config{MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	if legacy.MinVersion != tls.VersionTLS12 || len(legacy.CurvePreferences) != 0 {
		t.Fatalf("off changed the config: %+v", legacy)
	}

	t.Setenv("STRATA_TLS_PQC", "inherit")
	if _, err := Apply(&tls.Config{}); err == nil {
		t.Fatal("expected invalid policy error")
	}
}
