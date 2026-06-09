package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"golang.org/x/time/rate"
)

func TestUserRateLimit(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("Allow search", func(t *testing.T) {
		r := gin.New()
		r.Use(func(c *gin.Context) {
			c.Set("userID", "user1")
			c.Next()
		})
		r.Use(UserRateLimit(rate.Limit(100), 100))
		r.GET("/test", func(c *gin.Context) {
			c.String(http.StatusOK, "ok")
		})

		w := httptest.NewRecorder()
		req, _ := http.NewRequest("GET", "/test", nil)
		r.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}
	})

	t.Run("Exceed limit", func(t *testing.T) {
		r := gin.New()
		r.Use(func(c *gin.Context) {
			c.Set("userID", "user2")
			c.Next()
		})
		// Лимит 1 запрос в секунду, баккет 1
		r.Use(UserRateLimit(rate.Limit(1), 1))
		r.GET("/test", func(c *gin.Context) {
			c.String(http.StatusOK, "ok")
		})

		// Первый запрос ок
		w1 := httptest.NewRecorder()
		req1, _ := http.NewRequest("GET", "/test", nil)
		r.ServeHTTP(w1, req1)
		if w1.Code != http.StatusOK {
			t.Errorf("expected 200 for first request, got %d", w1.Code)
		}

		// Второй запрос сразу же - должен быть 429
		w2 := httptest.NewRecorder()
		req2, _ := http.NewRequest("GET", "/test", nil)
		r.ServeHTTP(w2, req2)
		if w2.Code != http.StatusTooManyRequests {
			t.Errorf("expected 429 for second request, got %d", w2.Code)
		}
	})

	t.Run("No userID - bypass", func(t *testing.T) {
		r := gin.New()
		r.Use(UserRateLimit(rate.Limit(1), 1))
		r.GET("/test", func(c *gin.Context) {
			c.String(http.StatusOK, "ok")
		})

		// Без userID лимитер должен пропускать
		for i := 0; i < 5; i++ {
			w := httptest.NewRecorder()
			req, _ := http.NewRequest("GET", "/test", nil)
			r.ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Errorf("expected 200, got %d", w.Code)
			}
		}
	})
}

