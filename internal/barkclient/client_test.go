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

package barkclient

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T, name string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(
		rand.Reader,
		tmpl,
		tmpl,
		&key.PublicKey,
		key,
	)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return &testCA{
		cert: cert,
		key:  key,
		pem:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

// issue returns a PEM certificate and key signed by the CA.
func (ca *testCA) issue(
	t *testing.T,
	tmpl *x509.Certificate,
) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl.SerialNumber = big.NewInt(time.Now().UnixNano())
	tmpl.NotBefore = time.Now().Add(-time.Hour)
	tmpl.NotAfter = time.Now().Add(time.Hour)
	tmpl.KeyUsage = x509.KeyUsageDigitalSignature
	der, err := x509.CreateCertificate(
		rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key,
	)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func (ca *testCA) server(t *testing.T) tls.Certificate {
	t.Helper()
	certPEM, keyPEM := ca.issue(t, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "bark"},
		DNSNames:    []string{"node.ns.svc"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	return pair
}

func (ca *testCA) client(t *testing.T, cn string) (certPEM, keyPEM []byte) {
	t.Helper()
	return ca.issue(t, &x509.Certificate{
		Subject:     pkix.Name{CommonName: cn},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
}

// seen records what the server observed of the last request.
type seen struct {
	mu        sync.Mutex
	proto     int
	tls       uint16
	cn        string
	cnOnly    bool
	protocol  string
	mediaType string
}

// newBark serves the Connect shape Bark's LifecycleService answers with,
// admitting only a client certificate the client CA verified, as Bark's
// pinned-certificate interceptor does.
func newBark(
	t *testing.T,
	serverCA, clientCA *testCA,
) (*httptest.Server, *seen) {
	t.Helper()
	s := &seen{}
	mux := http.NewServeMux()
	mux.HandleFunc(
		LifecycleGetStatusProcedure,
		func(w http.ResponseWriter, r *http.Request) {
			s.mu.Lock()
			s.proto = r.ProtoMajor
			s.tls = r.TLS.Version
			s.protocol = r.Header.Get("Connect-Protocol-Version")
			s.mediaType = r.Header.Get("Content-Type")
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			if len(r.TLS.VerifiedChains) == 0 {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"code":"unauthenticated",` +
					`"message":"this bark service requires a verified ` +
					`client certificate"}`))
				return
			}
			leaf := r.TLS.VerifiedChains[0][0]
			s.mu.Lock()
			s.cn = leaf.Subject.CommonName
			s.cnOnly = len(leaf.Subject.Names) == 1
			s.mu.Unlock()
			if leaf.Subject.CommonName != "system:dingo-operator" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"code":"permission_denied",` +
					`"message":"the client certificate is not pinned"}`))
				return
			}
			_, _ = w.Write([]byte(`{
				"state": "LIFECYCLE_STATE_RUNNING",
				"health": "HEALTH_STATUS_HEALTHY",
				"uptime": "12.500s",
				"version": "v0.104.0",
				"sync": {
					"synced": true,
					"tip": {"hash": "ab12", "slot": "123456789",
						"blockNumber": "4242"},
					"estimatedNetworkTipSlot": "123456790",
					"slotsBehind": "1"
				}
			}`))
		},
	)
	srv := httptest.NewUnstartedServer(mux)
	srv.EnableHTTP2 = true
	pool := x509.NewCertPool()
	pool.AddCert(clientCA.cert)
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{serverCA.server(t)},
		ClientCAs:    pool,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		MinVersion:   tls.VersionTLS13,
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, s
}

func TestGetLifecycleStatusOverMutualTLS(t *testing.T) {
	ca := newTestCA(t, "cluster")
	srv, s := newBark(t, ca, ca)
	certPEM, keyPEM := ca.client(t, "system:dingo-operator")
	c, err := NewClient(Config{
		Endpoint:   srv.URL,
		CACert:     ca.pem,
		ClientCert: certPEM,
		ClientKey:  keyPEM,
	})
	require.NoError(t, err)
	defer c.Close()

	status, err := c.GetLifecycleStatus(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "LIFECYCLE_STATE_RUNNING", status.State)
	assert.Equal(t, "HEALTH_STATUS_HEALTHY", status.Health)
	assert.Equal(t, "12.500s", status.Uptime)
	assert.Equal(t, "v0.104.0", status.Version)
	assert.True(t, status.Sync.Synced)
	require.NotNil(t, status.Sync.Tip)
	assert.Equal(t, Uint64JS(123456789), status.Sync.Tip.Slot)
	assert.Equal(t, Uint64JS(4242), status.Sync.Tip.BlockNumber)
	assert.Equal(t, Uint64JS(1), status.Sync.SlotsBehind)
	assert.Nil(t, status.Deadline)

	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Equal(t, 2, s.proto, "HTTP/2")
	assert.Equal(t, uint16(tls.VersionTLS13), s.tls)
	assert.Equal(t, "system:dingo-operator", s.cn)
	assert.True(t, s.cnOnly, "subject is the common name alone")
	assert.Equal(t, "1", s.protocol)
	assert.Equal(t, "application/json", s.mediaType)
}

func TestCallUnaryServerNameOverride(t *testing.T) {
	ca := newTestCA(t, "cluster")
	srv, _ := newBark(t, ca, ca)
	certPEM, keyPEM := ca.client(t, "system:dingo-operator")
	c, err := NewClient(Config{
		Endpoint:   srv.URL,
		ServerName: "node.ns.svc",
		CACert:     ca.pem,
		ClientCert: certPEM,
		ClientKey:  keyPEM,
	})
	require.NoError(t, err)
	defer c.Close()
	_, err = c.GetLifecycleStatus(context.Background())
	require.NoError(t, err)

	wrong, err := NewClient(Config{
		Endpoint:   srv.URL,
		ServerName: "other.ns.svc",
		CACert:     ca.pem,
		ClientCert: certPEM,
		ClientKey:  keyPEM,
	})
	require.NoError(t, err)
	defer wrong.Close()
	_, err = wrong.GetLifecycleStatus(context.Background())
	require.Error(t, err)
	var hostErr x509.HostnameError
	assert.ErrorAs(t, err, &hostErr)
}

func TestCallUnaryRefusesUntrustedServer(t *testing.T) {
	serverCA := newTestCA(t, "server")
	srv, _ := newBark(t, serverCA, serverCA)
	other := newTestCA(t, "other")
	certPEM, keyPEM := serverCA.client(t, "system:dingo-operator")
	c, err := NewClient(Config{
		Endpoint:   srv.URL,
		CACert:     other.pem,
		ClientCert: certPEM,
		ClientKey:  keyPEM,
	})
	require.NoError(t, err)
	defer c.Close()
	_, err = c.GetLifecycleStatus(context.Background())
	require.Error(t, err)
	var unknown x509.UnknownAuthorityError
	assert.ErrorAs(t, err, &unknown)
	var barkErr *Error
	assert.False(t, errors.As(err, &barkErr), "not a procedure error")
}

func TestCallUnaryDecodesConnectErrors(t *testing.T) {
	ca := newTestCA(t, "cluster")
	clientsCA := newTestCA(t, "clients")
	srv, _ := newBark(t, ca, clientsCA)
	tests := []struct {
		name       string
		cert       func() ([]byte, []byte)
		wantCode   string
		wantStatus int
	}{
		{
			name:       "no client certificate",
			cert:       func() ([]byte, []byte) { return nil, nil },
			wantCode:   "unauthenticated",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "certificate from a CA the server does not trust",
			cert: func() ([]byte, []byte) {
				return ca.client(t, "system:dingo-operator")
			},
			wantCode:   "unauthenticated",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "verified but unauthorized common name",
			cert: func() ([]byte, []byte) {
				return clientsCA.client(t, "dingoctl")
			},
			wantCode:   "permission_denied",
			wantStatus: http.StatusForbidden,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			certPEM, keyPEM := tc.cert()
			c, err := NewClient(Config{
				Endpoint:   srv.URL,
				CACert:     ca.pem,
				ClientCert: certPEM,
				ClientKey:  keyPEM,
			})
			require.NoError(t, err)
			defer c.Close()
			_, err = c.GetLifecycleStatus(context.Background())
			var barkErr *Error
			require.ErrorAs(t, err, &barkErr)
			assert.Equal(t, tc.wantCode, barkErr.Code)
			assert.Equal(t, tc.wantStatus, barkErr.HTTPStatus)
			assert.NotEmpty(t, barkErr.Message)
		})
	}
}

func TestCallUnaryRefusesRedirects(t *testing.T) {
	var redirected atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) {
			redirected.Add(1)
			_, _ = w.Write([]byte(`{}`))
		},
	))
	defer target.Close()
	require.Contains(t, target.URL, "http://")

	ca := newTestCA(t, "cluster")
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", target.URL+r.URL.Path)
			w.WriteHeader(http.StatusTemporaryRedirect)
		},
	))
	srv.EnableHTTP2 = true
	srv.TLS = &tls.Config{
		Certificates: []tls.Certificate{ca.server(t)},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
	srv.StartTLS()
	defer srv.Close()

	certPEM, keyPEM := ca.client(t, "system:dingo-operator")
	c, err := NewClient(Config{
		Endpoint:   srv.URL,
		CACert:     ca.pem,
		ClientCert: certPEM,
		ClientKey:  keyPEM,
	})
	require.NoError(t, err)
	defer c.Close()

	err = c.CallUnary(
		context.Background(), LifecycleGetStatusProcedure, struct{}{}, nil,
	)
	assert.Zero(t, redirected.Load(), "requests to the redirect target")
	var barkErr *Error
	require.ErrorAs(t, err, &barkErr)
	require.NotNil(t, barkErr)
	assert.Equal(t, http.StatusTemporaryRedirect, barkErr.HTTPStatus)
}

func TestNewClientValidatesConfig(t *testing.T) {
	ca := newTestCA(t, "cluster")
	certPEM, keyPEM := ca.client(t, "system:dingo-operator")
	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{"no endpoint", Config{CACert: ca.pem}, "endpoint is required"},
		{
			"plaintext endpoint",
			Config{Endpoint: "http://node:3003", CACert: ca.pem},
			"https",
		},
		{
			"no CA",
			Config{Endpoint: "https://node:3003"},
			"no PEM certificate",
		},
		{
			"certificate without key",
			Config{
				Endpoint:   "https://node:3003",
				CACert:     ca.pem,
				ClientCert: certPEM,
			},
			"together",
		},
		{
			"mismatched pair",
			Config{
				Endpoint:   "https://node:3003",
				CACert:     ca.pem,
				ClientCert: certPEM,
				ClientKey:  []byte("not a key"),
			},
			"client key pair",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewClient(tc.cfg)
			require.ErrorContains(t, err, tc.want)
		})
	}
	_, err := NewClient(Config{
		Endpoint:   "https://node:3003",
		CACert:     ca.pem,
		ClientCert: certPEM,
		ClientKey:  keyPEM,
	})
	require.NoError(t, err)
}

func TestUint64JSAcceptsStringsAndNumbers(t *testing.T) {
	var got struct {
		A Uint64JS `json:"a"`
		B Uint64JS `json:"b"`
		C Uint64JS `json:"c"`
	}
	require.NoError(t, json.Unmarshal(
		[]byte(`{"a":"18446744073709551615","b":7,"c":null}`), &got,
	))
	assert.Equal(t, Uint64JS(18446744073709551615), got.A)
	assert.Equal(t, Uint64JS(7), got.B)
	assert.Equal(t, Uint64JS(0), got.C)
	require.Error(t, json.Unmarshal([]byte(`{"a":"-1"}`), &got))
}
