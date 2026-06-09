package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestServiceKeyGuard(t *testing.T) {
	gin.SetMode(gin.TestMode)
	expectedKey := "test-key"
	guard := ServiceKeyGuard(expectedKey)

	r := gin.New()
	r.GET("/protected", guard, func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	t.Run("Valid key", func(t *testing.T) {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/protected", nil)
		req.Header.Set("x-internal-api-key", expectedKey)
		r.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}
	})

	t.Run("Invalid key", func(t *testing.T) {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/protected", nil)
		req.Header.Set("x-internal-api-key", "wrong-key")
		r.ServeHTTP(w, req)

		if w.Code != http.StatusUnauthorized {
			t.Errorf("expected 401, got %d", w.Code)
		}
	})
}

func TestAdminOnly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/admin", func(c *gin.Context) {
		// Mock role injection
		role := c.Query("role")
		if role != "" {
			c.Set("role", role)
		}
		c.Next()
	}, AdminOnly(), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	t.Run("Success as admin", func(t *testing.T) {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/admin?role=ADMIN", nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}
	})

	t.Run("Forbidden as user", func(t *testing.T) {
		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/admin?role=USER", nil)
		r.ServeHTTP(w, req)
		if w.Code != http.StatusForbidden {
			t.Errorf("expected 403, got %d", w.Code)
		}
	})
}

