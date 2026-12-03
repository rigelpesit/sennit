package localbridge

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Names of the Telegram API credentials (https://my.telegram.org/apps), both
// as environment variables and as keys in the credentials file.
const (
	EnvAppID   = "TG_APP_ID"
	EnvAppHash = "TG_APP_HASH"
	// EnvFile overrides where the credentials file is.
	EnvFile = "TG_ENV_FILE"
)

// defaultEnvFile is relative to the home directory, outside any checkout, so
// the credentials can't be committed by accident.
var defaultEnvFile = filepath.Join("Documents", "weft_local_bridge", "telegram.env")

// fillTelegramCredentials completes cfg from the environment, then from the
// credentials file. Values already in cfg win. Errors never contain values.
func fillTelegramCredentials(cfg *Config) error {
	if cfg.TelegramAPIID != 0 && cfg.TelegramAPIHash != "" {
		return nil
	}
	if cfg.TelegramAPIID != 0 || cfg.TelegramAPIHash != "" {
		return errors.New("telegram_api_id and telegram_api_hash must be given together")
	}
	appID, appHash := os.Getenv(EnvAppID), os.Getenv(EnvAppHash)
	if appID == "" || appHash == "" {
		path := os.Getenv(EnvFile)
		if path == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return err
			}
			path = filepath.Join(home, defaultEnvFile)
		}
		values, err := readEnvFile(path)
		if err != nil {
			return fmt.Errorf("no Telegram credentials: set %s and %s, or put them in a file: %w", EnvAppID, EnvAppHash, err)
		}
		appID, appHash = values[EnvAppID], values[EnvAppHash]
		if appID == "" || appHash == "" {
			return fmt.Errorf("%s must set both %s and %s", path, EnvAppID, EnvAppHash)
		}
	}
	n, err := strconv.Atoi(appID)
	if err != nil || n <= 0 {
		return fmt.Errorf("%s is not a positive number", EnvAppID) // don't echo the value
	}
	cfg.TelegramAPIID, cfg.TelegramAPIHash = n, appHash
	return nil
}

// readEnvFile reads KEY=value lines; blank lines, # comments, a leading
// "export" and quotes around the value are accepted.
func readEnvFile(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	values := make(map[string]string)
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(strings.TrimPrefix(line, "export "), "=")
		if ok {
			values[strings.TrimSpace(key)] = strings.Trim(strings.TrimSpace(value), `"'`)
		}
	}
	return values, scanner.Err()
}
