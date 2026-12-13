package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/strahe/synaps3/internal/securetoken"
	"golang.org/x/crypto/bcrypt"
)

const adminInitialPasswordFileName = "admin-initial-password"

// AdminAuthBootstrap contains generated local admin credentials and session secret.
type AdminAuthBootstrap struct {
	Password      string
	PasswordHash  string
	SessionSecret string
}

// NewAdminAuthBootstrap generates a password, bcrypt hash, and session secret.
func NewAdminAuthBootstrap() (AdminAuthBootstrap, error) {
	password, err := securetoken.URL(15)
	if err != nil {
		return AdminAuthBootstrap{}, fmt.Errorf("generating admin password: %w", err)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return AdminAuthBootstrap{}, fmt.Errorf("hashing admin password: %w", err)
	}
	sessionSecret, err := securetoken.URL(32)
	if err != nil {
		return AdminAuthBootstrap{}, fmt.Errorf("generating admin session secret: %w", err)
	}
	return AdminAuthBootstrap{
		Password:      password,
		PasswordHash:  string(hash),
		SessionSecret: sessionSecret,
	}, nil
}

func WriteAdminInitialPasswordFile(appDir, password string) (string, error) {
	password = strings.TrimSpace(password)
	if password == "" {
		return "", fmt.Errorf("admin initial password is empty")
	}
	path := AdminInitialPasswordFilePath(appDir)
	if err := ReplaceAdminInitialPasswordFile(appDir, []byte(password+"\n"), 0o600); err != nil {
		return "", err
	}
	return path, nil
}

// ReplaceAdminInitialPasswordFile durably replaces the admin initial password
// file in appDir with data.
func ReplaceAdminInitialPasswordFile(appDir string, data []byte, mode os.FileMode) error {
	path := AdminInitialPasswordFilePath(appDir)
	if err := replaceFile(path, adminInitialPasswordFileName+".*.tmp", data, mode); err != nil {
		return fmt.Errorf("replacing admin initial password file %s: %w", path, err)
	}
	return nil
}

// AdminInitialPasswordFilePath returns the generated Admin password file path.
func AdminInitialPasswordFilePath(appDir string) string {
	return filepath.Join(appDir, adminInitialPasswordFileName)
}

// ReadAdminInitialPasswordFile reads a generated Admin password if the file exists.
func ReadAdminInitialPasswordFile(appDir string) (string, bool, error) {
	path := AdminInitialPasswordFilePath(appDir)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", true, fmt.Errorf("reading admin initial password file %s: %w", path, err)
	}
	password := strings.TrimSpace(string(data))
	if password == "" {
		return "", true, fmt.Errorf("admin initial password file %s is empty", path)
	}
	return password, true, nil
}
