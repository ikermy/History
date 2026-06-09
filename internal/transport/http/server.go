package http

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/ikermy/history/internal/config"
	"github.com/ikermy/history/internal/transport/http/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"golang.org/x/time/rate"

	_ "github.com/ikermy/history/docs" // Swagger docs
	swaggerFiles "github.com/swaggo/files"
	ginSwagger "github.com/swaggo/gin-swagger"
)

type Server struct {
	httpServer *http.Server
	router     *gin.Engine
}

func NewServer(cfg config.Config, h *Handler) *Server {
	// В продакшене переключаем gin в Releasemode
	gin.SetMode(gin.ReleaseMode)

	r := gin.New()
	r.Use(gin.Recovery())

	// (п.10.1 ТЗ): Метрики Prometheus
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	// Swagger UI
	r.GET("/swagger/*any", ginSwagger.WrapHandler(swaggerFiles.Handler))

	// CORS Middleware
	r.Use(corsMiddleware())

	// Группа без авторизации
	r.GET("/api/healthz", h.Healthz)
	r.GET("/api/readyz", h.Readyz)

	// Пользовательская группа (через JWT)
	userRouter := r.Group("/api")
	userRouter.Use(middleware.JWTAuth(cfg.JWTAccessSecret))
	userRouter.Use(middleware.UserRateLimit(rate.Limit(100), 100)) // 100 req/sec
	{
		// Поддержка двух путей /api/barcodes/history и /api/v1/history
		userRouter.GET("/barcodes/history", h.GetHistory)
		userRouter.GET("/v1/history", h.GetHistory)                   // (п.8.1 ТЗ)
		userRouter.GET("/v1/history/stats", h.GetStats)               // (п.8.1 ТЗ)
		userRouter.GET("/v1/history/bulk/:batchId", h.GetBulkHistory) // (п.5.3, п.8.1 ТЗ)
		userRouter.GET("/v1/history/bulk/:batchId/stats", h.GetBulkHistoryStats) // (Discrepancy #2)

		userRouter.GET("/barcodes/:id", h.GetBarcode)       // (п.8.1 ТЗ)
		userRouter.GET("/barcodes/status/:id", h.GetStatus) // (п.7.5.1 ТЗ)
		userRouter.DELETE("/barcodes/:id", h.DeleteBarcode) // (п.7.1 ТЗ)

		// Batch
		userRouter.POST("/barcodes/batch", h.BatchGetBarcodes) // (п.5.1 ТЗ)
	}

	// Админская группа (JWT + Admin)
	adminRouter := r.Group("/api/admin")
	adminRouter.Use(middleware.JWTAuth(cfg.JWTAccessSecret), middleware.AdminOnly())
	{
		adminRouter.GET("/barcodes", h.AdminGetBarcodes)          // (п.8.1 ТЗ)
		adminRouter.GET("/barcodes/:id", h.AdminGetBarcode)       // (п.8.1 ТЗ)
		adminRouter.DELETE("/barcodes/:id", h.AdminDeleteBarcode) // (п.7.1 ТЗ)
		adminRouter.PATCH("/status/:id", h.AdminEditStatus)       // (п.7.5.2 ТЗ)

		// (п.13.7 ТЗ): DLQ Management
		adminRouter.POST("/dlq/reprocess/:messageId", h.AdminReprocessDLQ)
		adminRouter.GET("/dlq/stats", h.AdminGetDLQStats)
	}

	// Внутренняя группа для BFF (через ServiceKeyGuard)
	internalRouter := r.Group("/internal")
	internalRouter.Use(middleware.ServiceKeyGuard(cfg.ServiceKey))
	{
		internalRouter.GET("/barcode/:id", h.InternalGetBarcode)
		internalRouter.GET("/barcode/:id/check-free-edit", h.InternalCheckFreeEdit)
		internalRouter.POST("/failed-generation", h.InternalFailedGeneration)
		internalRouter.POST("/history/batch", h.InternalBatchGetBarcodes) // (Discrepancy #3)
	}

	httpServer := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      r,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	return &Server{
		httpServer: httpServer,
		router:     r,
	}
}

func (s *Server) Start() error {
	log.Printf("http server: listening on %s", s.httpServer.Addr)
	if err := s.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	log.Println("http server: shutting down gracefully...")
	return s.httpServer.Shutdown(ctx)
}

func corsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Credentials", "true")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization, accept, origin, Cache-Control, X-Requested-With, x-internal-api-key")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS, GET, PUT, DELETE, PATCH")

		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}

		c.Next()
	}
}
