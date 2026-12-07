package dashboard

import (
	"bufio"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/static"
	"github.com/sandrolain/events-bridge/src/telemetry"
)

type Server struct {
	app     *fiber.App
	store   *Store
	metrics *telemetry.LocalMetrics
}

//go:embed all:web
var webAssets embed.FS

func NewServer(store *Store, metrics *telemetry.LocalMetrics) *Server {
	s := &Server{store: store, metrics: metrics}
	app := fiber.New(fiber.Config{ReadTimeout: 10 * time.Second, WriteTimeout: 0, IdleTimeout: 60 * time.Second})
	app.Use(func(c fiber.Ctx) error {
		c.Set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'")
		c.Set("X-Content-Type-Options", "nosniff")
		c.Set("Referrer-Policy", "no-referrer")
		return c.Next()
	})
	s.registerHealth(app)
	s.registerMetrics(app)
	s.registerRunRoutes(app)
	s.registerLogRoute(app)
	s.registerStatic(app)
	s.app = app
	return s
}

func (s *Server) registerHealth(app *fiber.App) {
	app.Get("/api/v1/health", func(c fiber.Ctx) error { return c.JSON(fiber.Map{"status": "ok"}) })
}

func (s *Server) registerMetrics(app *fiber.App) {
	app.Get("/api/v1/metrics", func(c fiber.Ctx) error {
		if s.metrics == nil {
			return c.JSON(telemetry.MetricsSnapshot{})
		}
		return c.JSON(s.metrics.Snapshot())
	})
}

func (s *Server) registerRunRoutes(app *fiber.App) {
	app.Get("/api/v1/runs", s.listRuns)
	app.Get("/api/v1/runs/:id", s.getRun)
}

func (s *Server) listRuns(c fiber.Ctx) error {
	limit, err := strconv.Atoi(c.Query("limit", "25"))
	if err != nil {
		return fiber.ErrBadRequest
	}
	offset, err := strconv.Atoi(c.Query("offset", "0"))
	if err != nil {
		return fiber.ErrBadRequest
	}
	page, err := s.store.ListRuns(c.Context(), limit, offset)
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not list runs")
	}
	return c.JSON(page)
}

func (s *Server) getRun(c fiber.Ctx) error {
	run, err := s.store.GetRun(c.Context(), c.Params("id"))
	if errors.Is(err, ErrNotFound) {
		return fiber.ErrNotFound
	}
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not read run")
	}
	return c.JSON(run)
}

func (s *Server) registerLogRoute(app *fiber.App) {
	app.Get("/api/v1/runs/:id/logs", s.streamLogs)
}

func (s *Server) streamLogs(c fiber.Ctx) error {
	after, err := strconv.ParseInt(c.Get("Last-Event-ID", c.Query("after", "0")), 10, 64)
	if err != nil {
		return fiber.ErrBadRequest
	}
	subscription, err := s.store.Subscribe(c.Context(), c.Params("id"), after)
	if errors.Is(err, ErrNotFound) {
		return fiber.ErrNotFound
	}
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not subscribe to logs")
	}
	c.Set("Content-Type", "text/event-stream")
	c.Set("Cache-Control", "no-cache, no-transform")
	c.Set("X-Accel-Buffering", "no")
	c.Response().SetBodyStreamWriter(func(w *bufio.Writer) { streamSubscription(w, subscription) })
	return nil
}

func streamSubscription(w *bufio.Writer, subscription SubscribeResult) {
	defer subscription.Cancel()
	write := func(event LogEvent) error {
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "id: %d\nevent: log\ndata: %s\n\n", event.Sequence, payload); err != nil {
			return err
		}
		return w.Flush()
	}
	if subscription.Gap {
		if _, err := fmt.Fprint(w, "event: gap\ndata: {}\n\n"); err != nil {
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
	for _, event := range subscription.Replay {
		if write(event) != nil {
			return
		}
	}
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case event, ok := <-subscription.Events:
			if !ok || write(event) != nil {
				return
			}
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			if err := w.Flush(); err != nil {
				return
			}
		}
	}
}

func (s *Server) registerStatic(app *fiber.App) {
	webFS, err := fs.Sub(webAssets, "web")
	if err != nil {
		webFS = webAssets
	}
	index, err := webAssets.ReadFile("web/index.html")
	if err != nil {
		index = []byte("Dashboard assets unavailable")
	}
	app.Use("/", static.New("", static.Config{FS: webFS, NotFoundHandler: func(c fiber.Ctx) error {
		c.Type("html", "utf-8")
		return c.Send(index)
	}}))
}

func (s *Server) Listen(address string) error        { return s.app.Listen(address) }
func (s *Server) Shutdown(ctx context.Context) error { return s.app.ShutdownWithContext(ctx) }
