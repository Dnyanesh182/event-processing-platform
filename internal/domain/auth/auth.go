// Package auth defines domain entities for authentication and authorization.
package auth

import (
	"time"

	"github.com/google/uuid"
)

// User represents an authenticated user in the system.
type User struct {
	ID        string    `json:"id" bson:"_id"`
	Email     string    `json:"email" bson:"email"`
	Name      string    `json:"name" bson:"name"`
	Role      Role      `json:"role" bson:"role"`
	APIKeys   []APIKey  `json:"api_keys,omitempty" bson:"api_keys"`
	CreatedAt time.Time `json:"created_at" bson:"created_at"`
	UpdatedAt time.Time `json:"updated_at" bson:"updated_at"`
	LastLogin time.Time `json:"last_login,omitempty" bson:"last_login,omitempty"`
	Active    bool      `json:"active" bson:"active"`
}

// Role defines the authorization level of a user.
type Role string

const (
	RoleAdmin    Role = "admin"    // Full access to all features
	RoleOperator Role = "operator" // Read/write access to events and analytics
	RoleViewer   Role = "viewer"   // Read-only access to dashboards
	RoleIngester Role = "ingester" // Event ingestion only (for services)
)

// HasPermission checks if the role has the required permission.
func (r Role) HasPermission(required Role) bool {
	roleHierarchy := map[Role]int{
		RoleAdmin:    100,
		RoleOperator: 50,
		RoleViewer:   25,
		RoleIngester: 10,
	}
	return roleHierarchy[r] >= roleHierarchy[required]
}

// APIKey represents an API key for programmatic access.
type APIKey struct {
	ID         string    `json:"id" bson:"id"`
	Key        string    `json:"-" bson:"key_hash"`            // Stored as hash
	KeyPrefix  string    `json:"key_prefix" bson:"key_prefix"` // First 8 chars for identification
	Name       string    `json:"name" bson:"name"`
	Role       Role      `json:"role" bson:"role"`
	Scopes     []string  `json:"scopes" bson:"scopes"`
	CreatedAt  time.Time `json:"created_at" bson:"created_at"`
	ExpiresAt  time.Time `json:"expires_at,omitempty" bson:"expires_at,omitempty"`
	LastUsed   time.Time `json:"last_used,omitempty" bson:"last_used,omitempty"`
	UsageCount int64     `json:"usage_count" bson:"usage_count"`
	RateLimit  int       `json:"rate_limit" bson:"rate_limit"` // Requests per minute
	Active     bool      `json:"active" bson:"active"`
}

// NewAPIKey creates a new API key.
func NewAPIKey(name string, role Role, scopes []string, rateLimit int, expiresIn time.Duration) *APIKey {
	key := uuid.Must(uuid.NewV7()).String()
	now := time.Now().UTC()

	apiKey := &APIKey{
		ID:        uuid.Must(uuid.NewV7()).String(),
		Key:       key, // Will be hashed before storage
		KeyPrefix: key[:8],
		Name:      name,
		Role:      role,
		Scopes:    scopes,
		CreatedAt: now,
		RateLimit: rateLimit,
		Active:    true,
	}

	if expiresIn > 0 {
		apiKey.ExpiresAt = now.Add(expiresIn)
	}

	return apiKey
}

// IsExpired checks if the API key has expired.
func (k *APIKey) IsExpired() bool {
	if k.ExpiresAt.IsZero() {
		return false
	}
	return time.Now().After(k.ExpiresAt)
}

// IsValid checks if the API key is usable.
func (k *APIKey) IsValid() bool {
	return k.Active && !k.IsExpired()
}

// HasScope checks if the API key has a specific scope.
func (k *APIKey) HasScope(scope string) bool {
	for _, s := range k.Scopes {
		if s == scope || s == "*" {
			return true
		}
	}
	return false
}

// TokenClaims represents JWT token claims.
type TokenClaims struct {
	UserID    string   `json:"user_id"`
	Email     string   `json:"email"`
	Role      Role     `json:"role"`
	Scopes    []string `json:"scopes,omitempty"`
	IssuedAt  int64    `json:"iat"`
	ExpiresAt int64    `json:"exp"`
	TokenType string   `json:"token_type"` // "access" or "refresh"
}

// Session represents an active user session.
type Session struct {
	ID           string    `json:"id" bson:"_id"`
	UserID       string    `json:"user_id" bson:"user_id"`
	RefreshToken string    `json:"-" bson:"refresh_token_hash"`
	UserAgent    string    `json:"user_agent" bson:"user_agent"`
	IPAddress    string    `json:"ip_address" bson:"ip_address"`
	CreatedAt    time.Time `json:"created_at" bson:"created_at"`
	ExpiresAt    time.Time `json:"expires_at" bson:"expires_at"`
	LastActivity time.Time `json:"last_activity" bson:"last_activity"`
	Active       bool      `json:"active" bson:"active"`
}

// Credentials represents login credentials.
type Credentials struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

// AuthContext represents the authenticated context for a request.
type AuthContext struct {
	UserID     string
	Email      string
	Role       Role
	Scopes     []string
	AuthMethod string // "jwt" or "api_key"
	APIKeyID   string // If authenticated via API key
	RequestID  string
}

// CanIngest checks if the context has permission to ingest events.
func (c *AuthContext) CanIngest() bool {
	return c.Role.HasPermission(RoleIngester)
}

// CanQuery checks if the context has permission to query events.
func (c *AuthContext) CanQuery() bool {
	return c.Role.HasPermission(RoleViewer)
}

// CanManage checks if the context has permission to manage the system.
func (c *AuthContext) CanManage() bool {
	return c.Role.HasPermission(RoleAdmin)
}
