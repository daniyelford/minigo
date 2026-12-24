package coordinator

import (
	"net"
	"net/http"
	"time"
)

const (
	nodeDialTimeout           = 5 * time.Second
	nodeTLSHandshakeTimeout   = 5 * time.Second
	nodeResponseHeaderTimeout = 30 * time.Second
	nodeCleanupRequestTimeout = 5 * time.Second
)

var defaultNodeHTTPClient = &http.Client{
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   nodeDialTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   nodeTLSHandshakeTimeout,
		ResponseHeaderTimeout: nodeResponseHeaderTimeout,
	},
}
