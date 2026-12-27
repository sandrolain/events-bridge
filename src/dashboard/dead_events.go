package dashboard

import (
	"encoding/json"
	"errors"
	"mime"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/sandrolain/events-bridge/src/broker"
)

// DeadQueue reports the number of events held for a subscription.
type DeadQueue struct {
	Pipeline string `json:"pipeline"`
	Topic    string `json:"topic"`
	Dead     int    `json:"dead"`
}

// DeadEventInfo contains safe, payload-free information about a dead event.
type DeadEventInfo struct {
	ID       string            `json:"id"`
	Pipeline string            `json:"pipeline"`
	Topic    string            `json:"topic"`
	Attempts int               `json:"attempts"`
	Created  time.Time         `json:"created"`
	Size     int               `json:"size"`
	Metadata map[string]string `json:"metadata"`
}

// DeadEventStore provides dashboard access to broker dead queues.
type DeadEventStore interface {
	DeadQueues() []DeadQueue
	DeadEvents(pipeline, topic string, limit, offset int) ([]DeadEventInfo, error)
	RequeueDead(pipeline, topic, id string) error
	DeleteDead(pipeline, topic, id string) error
}

// SetDeadEventStore installs or removes the source used by dead-event routes.
// It is safe to call while the server is handling requests.
func (s *Server) SetDeadEventStore(store DeadEventStore, managementEnabled bool) {
	s.deadMu.Lock()
	s.deadStore = store
	s.deadManagementEnabled = managementEnabled
	s.deadMu.Unlock()
}

func (s *Server) deadEventStore() (DeadEventStore, bool) {
	s.deadMu.RLock()
	defer s.deadMu.RUnlock()
	return s.deadStore, s.deadManagementEnabled
}

func (s *Server) registerDeadEventRoutes(app *fiber.App) {
	app.Get("/api/v1/dead-queues", s.listDeadQueues)
	app.Get("/api/v1/dead-events", s.listDeadEvents)
	app.Post("/api/v1/dead-events/requeue", s.requeueDeadEvent)
	app.Post("/api/v1/dead-events/delete", s.deleteDeadEvent)
}

func (s *Server) listDeadQueues(c fiber.Ctx) error {
	if !safeDeadEventHost(c.Get("Host")) {
		return fiber.ErrForbidden
	}
	store, enabled := s.deadEventStore()
	queues := []DeadQueue{}
	if store != nil {
		queues = store.DeadQueues()
	}
	return c.JSON(fiber.Map{"managementEnabled": enabled, "queues": queues})
}

func (s *Server) listDeadEvents(c fiber.Ctx) error {
	if !safeDeadEventHost(c.Get("Host")) {
		return fiber.ErrForbidden
	}
	pipeline, topic := c.Query("pipeline"), c.Query("topic")
	if pipeline == "" || topic == "" || len([]rune(pipeline)) > 128 || len([]rune(topic)) > 128 {
		return fiber.ErrBadRequest
	}
	limit, err := strconv.Atoi(c.Query("limit", "50"))
	if err != nil || limit < 1 || limit > 500 {
		return fiber.ErrBadRequest
	}
	offset, err := strconv.Atoi(c.Query("offset", "0"))
	if err != nil || offset < 0 {
		return fiber.ErrBadRequest
	}
	store, _ := s.deadEventStore()
	if store == nil {
		return c.JSON([]DeadEventInfo{})
	}
	events, err := store.DeadEvents(pipeline, topic, limit, offset)
	if errors.Is(err, broker.ErrUnknownSubscription) {
		return fiber.ErrNotFound
	}
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not list dead events")
	}
	return c.JSON(events)
}

type deadEventAction struct {
	Pipeline string `json:"pipeline"`
	Topic    string `json:"topic"`
	ID       string `json:"id"`
}

func (s *Server) requeueDeadEvent(c fiber.Ctx) error {
	return s.mutateDeadEvent(c, true)
}

func (s *Server) deleteDeadEvent(c fiber.Ctx) error {
	return s.mutateDeadEvent(c, false)
}

func (s *Server) mutateDeadEvent(c fiber.Ctx, requeue bool) error {
	if !safeDeadEventHost(c.Get("Host")) {
		return fiber.ErrForbidden
	}
	store, enabled := s.deadEventStore()
	if !enabled {
		return fiber.ErrForbidden
	}
	mediaType, _, err := mime.ParseMediaType(c.Get("Content-Type"))
	if err != nil || !strings.EqualFold(mediaType, "application/json") {
		return fiber.ErrUnsupportedMediaType
	}
	if origin := c.Get("Origin"); origin != "" && !sameRequestHost(origin, c.Get("Host")) {
		return fiber.ErrForbidden
	}
	if site := c.Get("Sec-Fetch-Site"); site != "" && site != "same-origin" && site != "none" {
		return fiber.ErrForbidden
	}
	var action deadEventAction
	if err := json.Unmarshal(c.Body(), &action); err != nil || action.Pipeline == "" || action.Topic == "" || action.ID == "" || len([]rune(action.Pipeline)) > 128 || len([]rune(action.Topic)) > 128 || len([]rune(action.ID)) > 256 {
		return fiber.ErrBadRequest
	}
	if store == nil {
		return fiber.ErrNotFound
	}
	if requeue {
		err = store.RequeueDead(action.Pipeline, action.Topic, action.ID)
	} else {
		err = store.DeleteDead(action.Pipeline, action.Topic, action.ID)
	}
	if errors.Is(err, broker.ErrDeadEventNotFound) || errors.Is(err, broker.ErrUnknownSubscription) {
		return fiber.ErrNotFound
	}
	if errors.Is(err, broker.ErrQueueFull) {
		return fiber.NewError(fiber.StatusConflict, "dead event queue is full")
	}
	if err != nil {
		return fiber.NewError(fiber.StatusInternalServerError, "could not update dead event")
	}
	return c.SendStatus(fiber.StatusNoContent)
}

func safeDeadEventHost(authority string) bool {
	host := authority
	if parsedHost, _, err := net.SplitHostPort(authority); err == nil {
		host = parsedHost
	} else if strings.HasPrefix(authority, "[") && strings.HasSuffix(authority, "]") {
		host = strings.TrimSuffix(strings.TrimPrefix(authority, "["), "]")
	} else if strings.Count(authority, ":") > 1 {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	return net.ParseIP(host) != nil
}

func sameRequestHost(origin, authority string) bool {
	parsed, err := url.Parse(origin)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil {
		return false
	}
	return strings.EqualFold(parsed.Host, authority)
}
