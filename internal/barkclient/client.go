// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package barkclient calls a Dingo node's Bark services over mutual TLS
// with the Connect protocol's unary JSON encoding, using only the standard
// library.
package barkclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultTimeout bounds one call, connection included, as the operator's
	// other node clients do.
	DefaultTimeout = 10 * time.Second
	// maxResponseBytes bounds a response body the client reads.
	maxResponseBytes = 4 << 20
	// LifecycleGetStatusProcedure is Bark's LifecycleService/GetStatus.
	LifecycleGetStatusProcedure = "/bark.v1alpha1.lifecycle.LifecycleService/GetStatus"
)

// Config configures a Client.
type Config struct {
	// Endpoint is the base URL of the node's Bark listener, such as
	// https://node.ns.svc:3003.
	Endpoint string
	// ServerName overrides the host name the server certificate is verified
	// against; empty uses the endpoint's host.
	ServerName string
	// CACert is the PEM bundle that verifies the server certificate. It is
	// required: the system roots are never used.
	CACert []byte
	// ClientCert and ClientKey are the PEM client certificate and key, set
	// together or not at all.
	ClientCert []byte
	ClientKey  []byte
	// Timeout bounds one call; zero selects DefaultTimeout.
	Timeout time.Duration
}

// Client calls Bark unary procedures.
type Client struct {
	endpoint string
	http     *http.Client
}

// Error is an error a Bark procedure returned.
type Error struct {
	// Code is the Connect error code, such as permission_denied.
	Code    string `json:"code"`
	Message string `json:"message"`
	// HTTPStatus is the response status.
	HTTPStatus int `json:"-"`
}

func (e *Error) Error() string {
	if e.Message == "" {
		return "bark: " + e.Code
	}
	return "bark: " + e.Code + ": " + e.Message
}

// NewClient returns a Client for cfg.
func NewClient(cfg Config) (*Client, error) {
	if cfg.Endpoint == "" {
		return nil, errors.New("barkclient: endpoint is required")
	}
	if !strings.HasPrefix(cfg.Endpoint, "https://") {
		return nil, errors.New("barkclient: endpoint must be an https URL")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cfg.CACert) {
		return nil, errors.New(
			"barkclient: CA certificate holds no PEM certificate",
		)
	}
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
		ServerName: cfg.ServerName,
	}
	if (len(cfg.ClientCert) == 0) != (len(cfg.ClientKey) == 0) {
		return nil, errors.New(
			"barkclient: client certificate and key are set together",
		)
	}
	if len(cfg.ClientCert) > 0 {
		pair, err := tls.X509KeyPair(cfg.ClientCert, cfg.ClientKey)
		if err != nil {
			return nil, fmt.Errorf("barkclient: client key pair: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{pair}
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout: timeout,
		}).DialContext,
		TLSClientConfig:       tlsConfig,
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   timeout,
		ResponseHeaderTimeout: timeout,
		MaxIdleConns:          2,
		IdleConnTimeout:       90 * time.Second,
	}
	return &Client{
		endpoint: strings.TrimSuffix(cfg.Endpoint, "/"),
		http: &http.Client{
			Transport: transport,
			Timeout:   timeout,
			// Bark never redirects. Following one could repeat the call to
			// another host, or over plain HTTP, so it is returned as an error.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Close releases the client's idle connections.
func (c *Client) Close() {
	c.http.CloseIdleConnections()
}

// CallUnary calls procedure with req encoded as JSON and decodes the reply
// into resp. A procedure error is returned as *Error.
func (c *Client) CallUnary(
	ctx context.Context,
	procedure string,
	req, resp any,
) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("barkclient: encode request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(
		ctx, http.MethodPost, c.endpoint+procedure, bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("barkclient: build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Connect-Protocol-Version", "1")
	httpReq.Header.Set(
		"Connect-Timeout-Ms",
		strconv.FormatInt(c.http.Timeout.Milliseconds(), 10),
	)
	httpResp, err := c.http.Do(httpReq)
	if err != nil {
		return fmt.Errorf("barkclient: call %s: %w", procedure, err)
	}
	defer httpResp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(httpResp.Body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("barkclient: read response: %w", err)
	}
	if len(data) > maxResponseBytes {
		return fmt.Errorf(
			"barkclient: response exceeds %d bytes", maxResponseBytes,
		)
	}
	if httpResp.StatusCode != http.StatusOK {
		e := &Error{HTTPStatus: httpResp.StatusCode}
		if json.Unmarshal(data, e) != nil || e.Code == "" {
			e.Code = "unknown"
			e.Message = "HTTP " + strconv.Itoa(httpResp.StatusCode)
		}
		return e
	}
	if resp == nil {
		return nil
	}
	if err := json.Unmarshal(data, resp); err != nil {
		return fmt.Errorf("barkclient: decode response: %w", err)
	}
	return nil
}

// LifecycleStatus is LifecycleService/GetStatus's reply.
type LifecycleStatus struct {
	// State is the LifecycleState name, such as LIFECYCLE_STATE_RUNNING.
	State string `json:"state"`
	// Health is the HealthStatus name, such as HEALTH_STATUS_HEALTHY.
	Health string `json:"health"`
	// Uptime is a protobuf JSON duration, such as 12.5s.
	Uptime  string     `json:"uptime"`
	Version string     `json:"version"`
	Sync    SyncStatus `json:"sync"`
	// Deadline is set while a stop or restart drains.
	Deadline *time.Time `json:"deadline,omitempty"`
}

// SyncStatus is the node's position relative to the chain.
type SyncStatus struct {
	Synced                  bool     `json:"synced"`
	Tip                     *Block   `json:"tip,omitempty"`
	EstimatedNetworkTipSlot Uint64JS `json:"estimatedNetworkTipSlot"`
	SlotsBehind             Uint64JS `json:"slotsBehind"`
}

// Block identifies a block.
type Block struct {
	Hash        string   `json:"hash"`
	Slot        Uint64JS `json:"slot"`
	BlockNumber Uint64JS `json:"blockNumber"`
}

// Uint64JS is a protobuf JSON uint64, which is encoded as a string and may
// be a number.
type Uint64JS uint64

// UnmarshalJSON accepts a quoted or bare decimal.
func (u *Uint64JS) UnmarshalJSON(data []byte) error {
	s := strings.Trim(string(data), `"`)
	if s == "" || s == "null" {
		*u = 0
		return nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return fmt.Errorf("barkclient: uint64 %s: %w", data, err)
	}
	*u = Uint64JS(n)
	return nil
}

// GetLifecycleStatus calls LifecycleService/GetStatus.
func (c *Client) GetLifecycleStatus(
	ctx context.Context,
) (*LifecycleStatus, error) {
	var status LifecycleStatus
	if err := c.CallUnary(
		ctx, LifecycleGetStatusProcedure, struct{}{}, &status,
	); err != nil {
		return nil, err
	}
	return &status, nil
}
