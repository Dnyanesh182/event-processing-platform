// Package auth defines repository interfaces for authentication.
package auth

import (
	"context"
)

// UserRepository defines the interface for user persistence.
type UserRepository interface {
	// Create creates a new user.
	Create(ctx context.Context, user *User, passwordHash string) error

	// FindByID retrieves a user by ID.
	FindByID(ctx context.Context, id string) (*User, error)

	// FindByEmail retrieves a user by email.
	FindByEmail(ctx context.Context, email string) (*User, string, error) // Returns user and password hash

	// Update updates an existing user.
	Update(ctx context.Context, user *User) error

	// UpdateLastLogin updates the last login timestamp.
	UpdateLastLogin(ctx context.Context, id string) error

	// Delete soft-deletes a user.
	Delete(ctx context.Context, id string) error

	// List retrieves users with pagination.
	List(ctx context.Context, offset, limit int) ([]*User, int64, error)
}

// APIKeyRepository defines the interface for API key persistence.
type APIKeyRepository interface {
	// Create creates a new API key.
	Create(ctx context.Context, userID string, apiKey *APIKey) error

	// FindByKeyHash retrieves an API key by its hash.
	FindByKeyHash(ctx context.Context, keyHash string) (*APIKey, string, error) // Returns key and owner user ID

	// FindByUserID retrieves all API keys for a user.
	FindByUserID(ctx context.Context, userID string) ([]*APIKey, error)

	// UpdateUsage updates the usage statistics for an API key.
	UpdateUsage(ctx context.Context, keyID string) error

	// Revoke deactivates an API key.
	Revoke(ctx context.Context, keyID string) error

	// Delete removes an API key.
	Delete(ctx context.Context, keyID string) error
}

// SessionRepository defines the interface for session persistence.
type SessionRepository interface {
	// Create creates a new session.
	Create(ctx context.Context, session *Session) error

	// FindByID retrieves a session by ID.
	FindByID(ctx context.Context, id string) (*Session, error)

	// FindByRefreshToken retrieves a session by refresh token hash.
	FindByRefreshToken(ctx context.Context, tokenHash string) (*Session, error)

	// UpdateActivity updates the last activity timestamp.
	UpdateActivity(ctx context.Context, id string) error

	// Revoke deactivates a session.
	Revoke(ctx context.Context, id string) error

	// RevokeAllForUser deactivates all sessions for a user.
	RevokeAllForUser(ctx context.Context, userID string) error

	// DeleteExpired removes expired sessions.
	DeleteExpired(ctx context.Context) (int64, error)
}
