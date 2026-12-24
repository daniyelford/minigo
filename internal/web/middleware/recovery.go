package middleware

import (
	"log"
	"net/http"
)

type recoveryResponseWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *recoveryResponseWriter) WriteHeader(statusCode int) {
	if w.wroteHeader {
		return
	}

	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *recoveryResponseWriter) Write(data []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}

	return w.ResponseWriter.Write(data)
}

func (w *recoveryResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func Recovery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tracked := &recoveryResponseWriter{
			ResponseWriter: w,
		}

		defer func() {
			if recovered := recover(); recovered != nil {
				log.Printf(
					"panic recovered: request_id=%s panic=%v",
					RequestIDFromContext(r.Context()),
					recovered,
				)

				if !tracked.wroteHeader {
					http.Error(
						tracked,
						"internal server error",
						http.StatusInternalServerError,
					)
				}
			}
		}()

		next.ServeHTTP(tracked, r)
	})
}
