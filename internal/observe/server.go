package observe

import (
	"context"
	"errors"
	"net/http"
	"time"
)

func Serve(ctx context.Context, server *http.Server) error {
	serverDone := make(chan struct{})
	shutdownDone := make(chan error, 1)
	go func() {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			shutdownDone <- server.Shutdown(shutdownCtx)
		case <-serverDone:
			shutdownDone <- nil
		}
	}()
	err := server.ListenAndServe()
	close(serverDone)
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return errors.Join(err, <-shutdownDone)
}
