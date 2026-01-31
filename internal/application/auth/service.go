// Package auth provides authentication service implementation.
package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	domainauth "github.com/eventplatform/realtime-analytics/internal/domain/auth"
	"github.com/eventplatform/realtime-analytics/internal/pkg/config"
	"github.com/golang-jwt/jwt/v5"
)

var (
	ErrInvalidToken  = errors.New("invalid token")
	ErrTokenExpired  = errors.New("token expired")
	ErrInvalidAPIKey = errors.New("invalid API key")
	ErrAPIKeyExpired = errors.New("API key expired")
)

// Service provides authentication functionality.
type Service struct {
	config     config.AuthConfig
	apiKeyRepo domainauth.APIKeyRepository
}

// NewService creates a new auth service.
func NewService(cfg config.AuthConfig, apiKeyRepo domainauth.APIKeyRepository) *Service {
	return &Service{
		config:     cfg,
		apiKeyRepo: apiKeyRepo,
	}
}

// GenerateJWT generates a JWT token for a user.
func (s *Service) GenerateJWT(user *domainauth.User) (string, time.Time, error) {
	expiresAt := time.Now().Add(s.config.JWTExpiry)

	claims := jwt.MapClaims{
		"user_id": user.ID,
		"email":   user.Email,
		"role":    user.Role,
		"iat":     time.Now().Unix(),
		"exp":     expiresAt.Unix(),
		"type":    "access",
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signedToken, err := token.SignedString([]byte(s.config.JWTSecret))
	if err != nil {
		return "", time.Time{}, err
	}

	return signedToken, expiresAt, nil
}

// ValidateJWT validates a JWT token and returns the auth context.
func (s *Service) ValidateJWT(tokenString string) (*domainauth.AuthContext, error) {
	token, err := jwt.Parse(tokenString, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, ErrInvalidToken
		}
		return []byte(s.config.JWTSecret), nil
	})

	if err != nil {
		return nil, ErrInvalidToken
	}

	if !token.Valid {
		return nil, ErrInvalidToken
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return nil, ErrInvalidToken
	}

	// Check expiration
	if exp, ok := claims["exp"].(float64); ok {
		if time.Now().Unix() > int64(exp) {
			return nil, ErrTokenExpired
		}
	}

	return &domainauth.AuthContext{
		UserID:     claims["user_id"].(string),
		Email:      claims["email"].(string),
		Role:       domainauth.Role(claims["role"].(string)),
		AuthMethod: "jwt",
	}, nil
}

// ValidateAPIKey validates an API key and returns the auth context.
func (s *Service) ValidateAPIKey(key string) (*domainauth.AuthContext, error) {
	// Hash the key for lookup
	hash := s.hashKey(key)

	// In a real implementation, this would look up from MongoDB
	// For now, we'll create a mock implementation

	// For development, accept any key that starts with "dev-"
	if len(key) > 4 && key[:4] == "dev-" {
		return &domainauth.AuthContext{
			UserID:     "dev-user",
			Email:      "dev@localhost",
			Role:       domainauth.RoleAdmin,
			AuthMethod: "api_key",
			APIKeyID:   hash[:8],
		}, nil
	}

	return nil, ErrInvalidAPIKey
}

// hashKey creates a SHA-256 hash of the API key.
func (s *Service) hashKey(key string) string {
	hash := sha256.Sum256([]byte(key))
	return hex.EncodeToString(hash[:])
}

// GenerateAPIKey generates a new API key for a user.
func (s *Service) GenerateAPIKey(name string, role domainauth.Role, scopes []string, expiresIn time.Duration, rateLimit int) *domainauth.APIKey {
	return domainauth.NewAPIKey(name, role, scopes, rateLimit, expiresIn)
}
