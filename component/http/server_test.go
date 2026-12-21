package http_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	componenthttp "github.com/dobyte/due/component/http/v2"
	"github.com/gofiber/fiber/v3"
)

func TestNewServerWithMixedMiddlewares(t *testing.T) {
	var order []string

	fiberMW := fiber.Handler(func(ctx fiber.Ctx) error {
		order = append(order, "fiber")
		return ctx.Next()
	})
	dueMW := componenthttp.Handler(func(ctx componenthttp.Context) error {
		order = append(order, "due")
		return ctx.Next()
	})

	server := componenthttp.NewServer(
		componenthttp.WithAddr("127.0.0.1:0"),
		componenthttp.WithMiddlewares(fiberMW, dueMW),
	)
	server.Proxy().Router().Get("/ping", componenthttp.Handler(func(ctx componenthttp.Context) error {
		order = append(order, "handler")
		return ctx.SendString("pong")
	}))

	res, err := server.Proxy().App().Test(httptest.NewRequest(http.MethodGet, "/ping", nil))
	if err != nil {
		t.Fatalf("App.Test: %v", err)
	}
	defer res.Body.Close()

	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	if len(order) != 3 || order[0] != "fiber" || order[1] != "due" || order[2] != "handler" {
		t.Fatalf("middleware execution order = %v, want [fiber due handler]", order)
	}
}
