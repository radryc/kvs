package pqtls

import (
	"crypto/tls"
	"slices"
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
	want := []tls.CurveID{
		tls.X25519MLKEM768,
		tls.SecP256r1MLKEM768,
		tls.SecP384r1MLKEM1024,
	}
	if !slices.Equal(cfg.CurvePreferences, want) {
		t.Fatalf("curves = %v, want %v", cfg.CurvePreferences, want)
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
