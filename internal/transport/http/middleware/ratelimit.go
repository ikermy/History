package middleware

import (
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"
	"golang.org/x/time/rate"
)

type userRateLimiter struct {
	limiters map[string]*rate.Limiter
	mu       sync.Mutex
	r        rate.Limit
	b        int
}

func newUserRateLimiter(r rate.Limit, b int) *userRateLimiter {
	return &userRateLimiter{
		limiters: make(map[string]*rate.Limiter),
		r:        r,
		b:        b,
	}
}

func (i *userRateLimiter) getLimiter(userID string) *rate.Limiter {
	i.mu.Lock()
	defer i.mu.Unlock()

	limiter, exists := i.limiters[userID]
	if !exists {
		limiter = rate.NewLimiter(i.r, i.b)
		i.limiters[userID] = limiter
	}

	return limiter
}

func UserRateLimit(r rate.Limit, b int) gin.HandlerFunc {
	limiter := newUserRateLimiter(r, b)

	return func(c *gin.Context) {
		userID := c.GetString("userID")
		if userID == "" {
			c.Next()
			return
		}

		if !limiter.getLimiter(userID).Allow() {
			c.JSON(http.StatusTooManyRequests, gin.H{"error": "rate limit exceeded"})
			c.Abort()
			return
		}

		c.Next()
	}
}

