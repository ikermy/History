package config

import (
	"os"
	"testing"
)

func TestLoad(t *testing.T) {
	os.Setenv("PORT", "7777")
	os.Setenv("BARCODE_RETENTION_DAYS", "100")

	cfg := Load()

	if cfg.Port != "7777" {
		t.Errorf("expected 7777, got %s", cfg.Port)
	}
	if cfg.BarcodeRetentionDays != 100 {
		t.Errorf("expected 100, got %d", cfg.BarcodeRetentionDays)
	}
}

func TestGetEnvInt(t *testing.T) {
    os.Setenv("TEST_INT", "42")
    val := getEnvInt("TEST_INT", 10)
    if val != 42 {
        t.Errorf("expected 42, got %d", val)
    }

    valDefault := getEnvInt("NON_EXISTENT", 10)
    if valDefault != 10 {
        t.Errorf("expected 10, got %d", valDefault)
    }

    os.Setenv("INVALID_INT", "abc")
    valInvalid := getEnvInt("INVALID_INT", 10)
    if valInvalid != 10 {
        t.Errorf("expected 10, got %d", valInvalid)
    }
}

