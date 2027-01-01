package dashboard

import (
	"bufio"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/adaptor"
	"github.com/sandrolain/events-bridge/src/telemetry"
)

type Server struct {
	app                   *fiber.App
	store                 *Store
	metrics               *telemetry.LocalMetrics
	streamCtx             context.Context
	cancelStreams         context.CancelFunc
	deadMu                sync.RWMutex
	deadStore             DeadEventStore
	deadManagementEnabled bool
}

//go:embed all:web
var webAssets embed.FS

const healthPath = "/api/v1/health"

// NewServer creates the dashboard server. Requests under a name that is neither local nor in
// allowedHosts are refused.
func NewServer(store *Store, metrics *telemetry.LocalMetrics, allowedHosts ...string) *Server {
	streamCtx, cancelStreams := context.WithCancel(context.Background())
	s := &Server{store: store, metrics: metrics, streamCtx: streamCtx, cancelStreams: cancelStreams}
	app := fiber.New(fiber.Config{ReadTimeout: 10 * time.Second, WriteTimeout: 0, IdleTimeout: 60 * time.Second})
	app.Use(func(c fiber.Ctx) error {
		c.Set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'")
		c.Set("X-Content-Type-Options", "nosniff")
		c.Set("Referrer-Policy", "no-referrer")
		return c.Next()
	})
	app.Use(func(c fiber.Ctx) error {
		// Container health checks may use a service name, and the answer holds no data.
		if c.Path() != healthPath && !allowedDashboardHost(c.Host(), allowedHosts) {
			return fiber.ErrForbidden
		}
		return c.Next()
	})
	s.registerHealth(app)
	s.registerMetrics(app)
	s.registerRunRoutes(app)
	s.registerPipelineRoutes(app)
	s.registerComponentLogRoutes(app)
	s.registerDeadEventRoutes(app)
	s.registerLogRoute(app)
	s.registerStatic(app)
	s.app = app
	return s
}

// allowedDashboardHost reports whether authority is localhost, an IP address or an allowed name.
// It stops DNS rebinding: a page of another site reaches the dashboard only under its own name.
func allowedDashboardHost(authority string, allowedHosts []string) bool {
	host := authority
	if name, port, err := net.SplitHostPort(authority); err == nil {
		if number, err := strconv.Atoi(port); err != nil || number < 1 || number > 65535 {
			return false
		}
		host = name
	} else if inner, ok := strings.CutPrefix(authority, "["); ok {
		inner, ok = strings.CutSuffix(inner, "]")
		_, err := netip.ParseAddr(inner)
		return ok && err == nil
	} else if strings.Contains(authority, ":") {
		return false
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return true
	}
	// Case folding also matches some letters outside ASCII, which no valid name contains.
	if strings.IndexFunc(host, func(r rune) bool { return r > unicode.MaxASCII }) >= 0 {
		return false
	}
	return strings.EqualFold(host, "localhost") ||
		slices.ContainsFunc(allowedHosts, func(name string) bool { return strings.EqualFold(host, name) })
}

func (s *Server) registerHealth(app *fiber.App) {
	app.Get(healthPath, func(c fiber.Ctx) error { return c.JSON(fiber.Map{"status": "ok"}) })
}

func (s *Server) registerMetrics(app *fiber.App) {
	app.Get("/api/v1/metrics", func(c fiber.Ctx) error {
		if s.metrics == nil {
			return c.JSON(telemetry.MetricsSnapshot{})
		}
		snapshot := s.metrics.Snapshot()
		args := c.Request().URI().QueryArgs()
		if args.Has("pipeline") {
			pipeline := string(args.Peek("pipeline"))
			if len([]rune(pipeline)) > 128 {
				return fiber.ErrBadRequest
			}
			filtered := snapshot.Samples[:0]
			for _, sample := range snapshot.Samples {
				if sample.Pipeline == pipeline {
					filtered = append(filtered, sample)
				}
			}
			snapshot.Samples = filtered
		}
		return c.JSON(snapshot)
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
	queryArgs := c.Request().URI().QueryArgs()
	filter := RunFilter{Pipeline: c.Query("pipeline"), PipelineSet: queryArgs.Has("pipeline"), Outcome: c.Query("outcome"), Query: c.Query("q")}
	if len([]rune(filter.Pipeline)) > 128 || len([]rune(filter.Outcome)) > 32 || len([]rune(filter.Query)) > 200 {
		return fiber.ErrBadRequest
	}
	if strings.ContainsRune(filter.Query, '\x00') {
		return fiber.ErrBadRequest
	}
	if queryArgs.Has("since") {
		parsed, err := parseDashboardTime(queryArgs.Peek("since"))
		if err != nil {
			return fiber.ErrBadRequest
		}
		filter.Since = &parsed
	}
	if queryArgs.Has("until") {
		parsed, err := parseDashboardTime(queryArgs.Peek("until"))
		if err != nil {
			return fiber.ErrBadRequest
		}
		filter.Until = &parsed
	}
	if filter.Since != nil && filter.Until != nil && filter.Since.After(*filter.Until) {
		return fiber.ErrBadRequest
	}
	page, err := s.store.ListRunsFiltered(c.Context(), limit, offset, filter)
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not list runs")
	}
	return c.JSON(page)
}

func parseDashboardTime(raw []byte) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339, string(raw))
	if err != nil {
		return time.Time{}, err
	}
	if parsed.Before(time.Unix(0, math.MinInt64)) || parsed.After(time.Unix(0, math.MaxInt64)) {
		return time.Time{}, errors.New("timestamp is outside UnixNano range")
	}
	return parsed, nil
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

func (s *Server) registerComponentLogRoutes(app *fiber.App) {
	app.Get("/api/v1/log-components", s.listLogComponents)
	app.Get("/api/v1/log-components/:id/logs", s.listComponentLogs)
}

func (s *Server) listLogComponents(c fiber.Ctx) error {
	queryArgs := c.Request().URI().QueryArgs()
	pipeline := c.Query("pipeline")
	if len([]rune(pipeline)) > 128 {
		return fiber.ErrBadRequest
	}
	var pipelineFilter *string
	if queryArgs.Has("pipeline") {
		pipelineFilter = &pipeline
	}
	components, err := s.store.ListLogComponentsByPipeline(c.Context(), pipelineFilter)
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not list log components")
	}
	return c.JSON(components)
}

func (s *Server) registerPipelineRoutes(app *fiber.App) {
	app.Get("/api/v1/pipelines", func(c fiber.Ctx) error {
		if s.metrics == nil {
			return c.JSON([]telemetry.PipelineSnapshot{})
		}
		return c.JSON(s.metrics.Pipelines())
	})
}

func (s *Server) listComponentLogs(c fiber.Ctx) error {
	// Pipeline component IDs contain a slash, which arrives percent-encoded.
	componentID, err := url.PathUnescape(c.Params("id"))
	if err != nil {
		return fiber.ErrBadRequest
	}
	beforeRaw := c.Query("before")
	hasBefore := c.Request().URI().QueryArgs().Has("before")
	if hasBefore && c.Request().URI().QueryArgs().Has("after") {
		return fiber.ErrBadRequest
	}
	if hasBefore {
		before, err := strconv.ParseInt(beforeRaw, 10, 64)
		if err != nil || before <= 0 {
			return fiber.ErrBadRequest
		}
		limit, err := strconv.Atoi(c.Query("limit", "500"))
		if err != nil || limit < 1 || limit > 1000 {
			return fiber.ErrBadRequest
		}
		logs, err := s.store.ListComponentLogsBefore(c.Context(), componentID, before, limit)
		if err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, "could not list component logs")
		}
		return c.JSON(logs)
	}
	after, err := strconv.ParseInt(c.Query("after", "0"), 10, 64)
	if err != nil || after < 0 {
		return fiber.ErrBadRequest
	}
	limit, err := strconv.Atoi(c.Query("limit", "500"))
	if err != nil || limit < 1 || limit > 1000 {
		return fiber.ErrBadRequest
	}
	logs, err := s.store.ListComponentLogs(c.Context(), componentID, after, limit)
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not list component logs")
	}
	return c.JSON(logs)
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
	c.Response().SetBodyStreamWriter(func(w *bufio.Writer) { streamSubscription(w, subscription, s.streamCtx) })
	return nil
}

func streamSubscription(w *bufio.Writer, subscription SubscribeResult, ctx context.Context) {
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
		case <-ctx.Done():
			return
		}
	}
}

func (s *Server) registerStatic(app *fiber.App) {
	index, err := webAssets.ReadFile("web/index.html")
	if err != nil {
		index = []byte("Dashboard assets unavailable")
	}
	assetFS, err := fs.Sub(webAssets, "web/assets")
	if err == nil {
		assets := http.StripPrefix("/assets/", http.FileServer(http.FS(assetFS)))
		app.Get("/assets/*", adaptor.HTTPHandler(assets))
	} else {
		app.Get("/assets/*", func(c fiber.Ctx) error { return fiber.ErrNotFound })
	}
	serveIndex := func(c fiber.Ctx) error {
		c.Type("html", "utf-8")
		return c.Send(index)
	}
	app.Get("/", serveIndex)
	app.Get("/runs", serveIndex)
	app.Get("/runs/*", serveIndex)
	app.Get("/components", serveIndex)
	app.Get("/components/*", serveIndex)
	app.Get("/dead-events", serveIndex)
}

func (s *Server) Listen(address string) error { return s.app.Listen(address) }
func (s *Server) Shutdown(ctx context.Context) error {
	s.cancelStreams()
	return s.app.ShutdownWithContext(ctx)
}
