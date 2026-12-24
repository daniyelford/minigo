package middleware

import (
	"log"
	"net/http"
	"strings"
	"time"
	"unicode"
)

type accessLogResponseWriter struct {
	http.ResponseWriter
	statusCode   int
	bytesWritten int64
}

func sanitizeLogValue(value string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, value)
}
func requestLogPath(r *http.Request) string {
	if r.Pattern != "" {
		return sanitizeLogValue(r.Pattern)
	}

	return sanitizeLogValue(r.URL.Path)
}
func (w *accessLogResponseWriter) WriteHeader(statusCode int) {
	if w.statusCode != 0 {
		return
	}

	w.statusCode = statusCode
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *accessLogResponseWriter) Write(data []byte) (int, error) {
	if w.statusCode == 0 {
		w.WriteHeader(http.StatusOK)
	}

	n, err := w.ResponseWriter.Write(data)
	w.bytesWritten += int64(n)

	return n, err
}

func AccessLog(logger *log.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		tracked := &accessLogResponseWriter{
			ResponseWriter: w,
		}

		defer func() {
			if tracked.statusCode == 0 {
				tracked.statusCode = http.StatusOK
			}

			if logger != nil {
				logger.Printf(
					"request_id=%s method=%s path=%s status=%d bytes=%d duration=%s",
					sanitizeLogValue(RequestIDFromContext(r.Context())),
					sanitizeLogValue(r.Method),
					requestLogPath(r),
					tracked.statusCode,
					tracked.bytesWritten,
					time.Since(start),
				)
			}
		}()

		next.ServeHTTP(tracked, r)
	})
}
