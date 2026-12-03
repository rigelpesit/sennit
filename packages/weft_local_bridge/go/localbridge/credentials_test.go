package localbridge

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func isolate(t *testing.T, content string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "telegram.env")
	if content != "" {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv(EnvFile, path)
	t.Setenv(EnvAppID, "")
	t.Setenv(EnvAppHash, "")
}

func TestCredentialsFromFile(t *testing.T) {
	isolate(t, "# comment\n\nexport TG_APP_ID=123\r\nTG_APP_HASH=\"abc\"\n")
	var cfg Config
	if err := fillTelegramCredentials(&cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.TelegramAPIID != 123 || cfg.TelegramAPIHash != "abc" {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestCredentialsPrecedence(t *testing.T) {
	isolate(t, "TG_APP_ID=1\nTG_APP_HASH=file\n")
	t.Setenv(EnvAppID, "2")
	t.Setenv(EnvAppHash, "env")
	var cfg Config
	if err := fillTelegramCredentials(&cfg); err != nil || cfg.TelegramAPIHash != "env" {
		t.Fatalf("environment should win over the file: %+v, %v", cfg, err)
	}
	cfg = Config{TelegramAPIID: 3, TelegramAPIHash: "cfg"}
	if err := fillTelegramCredentials(&cfg); err != nil || cfg.TelegramAPIHash != "cfg" {
		t.Fatalf("explicit config should win: %+v, %v", cfg, err)
	}
}

func TestCredentialsErrors(t *testing.T) {
	for name, content := range map[string]string{
		"missing file": "",
		"missing hash": "TG_APP_ID=1\n",
		"bad id":       "TG_APP_ID=sekrit\nTG_APP_HASH=sekrit\n",
	} {
		t.Run(name, func(t *testing.T) {
			isolate(t, content)
			err := fillTelegramCredentials(&Config{})
			if err == nil {
				t.Fatal("expected an error")
			}
			if strings.Contains(err.Error(), "sekrit") {
				t.Fatal("error leaks a credential value")
			}
		})
	}
}
