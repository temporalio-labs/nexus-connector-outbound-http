package httpconnector

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/clients/go/httpapi"
	"github.com/temporalio/nexus-connector-outbound-http/httpconnector/httpcaller"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/test/testcerts"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/tlsfiles"
)

// newWithTLS is newWithWindow with the TLS setups and redirects followed.
func newWithTLS(t *testing.T, setups map[string]TLS) *HTTPActivities {
	t.Helper()
	return New(Config{
		RateLimitWindow: testWindow,
		AttemptTimeout:  DefaultAttemptTimeout,
		MaxDuration:     25 * time.Hour,
		SecretDomains:   map[string][]string{},
		AllowRedirects:  true,
		AllowHTTP:       true,
		TLS:             setups,
	}, settings.OS())
}

// setup is a TLS setup for domains with files.
func setup(t *testing.T, files tlsfiles.Files, domains ...string) TLS {
	t.Helper()
	cfg, err := files.Load()
	require.NoError(t, err)
	return TLS{Domains: domains, Config: cfg}
}

// tlsServer is an https server with the test CA's server certificate (for 127.0.0.1 and
// localhost), requiring a client certificate the CA signed if requireClient.
func tlsServer(t *testing.T, certs testcerts.Certs, requireClient bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	srv.TLS = certs.Server(t, requireClient)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func get(url string) httpapi.RequestInput { return httpapi.RequestInput{URL: url} }

func TestRequest_PrivateCA(t *testing.T) {
	certs := testcerts.New(t)
	srv := tlsServer(t, certs, false)

	_, err := runRequest(t, newWithTLS(t, nil), get(srv.URL))
	require.ErrorContains(t, err, "certificate", "without a setup, the system's CAs don't trust the test CA")

	a := newWithTLS(t, map[string]TLS{"INTERNAL": setup(t, tlsfiles.Files{ServerCA: certs.CA}, "127.0.0.1")})
	resp, err := runRequest(t, a, get(srv.URL))
	require.NoError(t, err)
	require.Equal(t, "ok", resp.Body)
}

func TestRequest_MTLS(t *testing.T) {
	certs := testcerts.New(t)
	srv := tlsServer(t, certs, true)

	caOnly := newWithTLS(t, map[string]TLS{"INTERNAL": setup(t, tlsfiles.Files{ServerCA: certs.CA}, "127.0.0.1")})
	_, err := runRequest(t, caOnly, get(srv.URL))
	require.Error(t, err, "the server requires a client certificate")

	mtls := map[string]TLS{"INTERNAL": setup(t, tlsfiles.Files{ServerCA: certs.CA, ClientCert: certs.ClientCert, ClientKey: certs.ClientKey}, "127.0.0.1")}
	resp, err := runRequest(t, newWithTLS(t, mtls), get(srv.URL))
	require.NoError(t, err)
	require.Equal(t, "ok", resp.Body)

	// The same server by another name, which has no setup: neither the CA nor the client
	// certificate is used.
	byName := strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
	_, err = runRequest(t, newWithTLS(t, mtls), get(byName))
	require.ErrorContains(t, err, "certificate")
}

func TestTLSRouter_Route(t *testing.T) {
	r := newTransport(http.DefaultTransport, map[string]TLS{
		"A_WIDE":   {Domains: []string{"example.com", "!skip.example.com"}, Config: nil},
		"Z_NARROW": {Domains: []string{"api.example.com"}, Config: nil},
	}).(*tlsRouter)
	name := func(host string) string {
		if rt := r.route(host); rt != nil {
			return rt.name
		}
		return ""
	}
	require.Equal(t, "A_WIDE", name("example.com"))
	require.Equal(t, "A_WIDE", name("www.example.com"))
	require.Equal(t, "Z_NARROW", name("api.example.com"), "the most specific entry wins")
	require.Equal(t, "Z_NARROW", name("v2.api.example.com"))
	require.Empty(t, name("skip.example.com"), "excluded")
	require.Empty(t, name("example.org"))
}

func TestNewTransport_NoSetupsIsTheBase(t *testing.T) {
	require.Equal(t, http.DefaultTransport, newTransport(http.DefaultTransport, nil))
}

// Unless HTTP_CONNECTOR_ALLOW_HTTP is true, an http URL is refused for good, unsent, naming the
// variable; https is allowed.
func TestRequest_HTTPRefusedByDefault(t *testing.T) {
	srv, hits := countingServer(t, http.StatusOK, "ok")
	a := New(Config{RateLimitWindow: testWindow, AttemptTimeout: DefaultAttemptTimeout, MaxDuration: time.Hour}, settings.Map{})

	require.NoError(t, a.CheckTLS("https://api.example.com/x"))
	require.ErrorContains(t, a.CheckTLS(srv.URL), `"127.0.0.1" is an http URL, and the Outbound Connector allows only https unless HTTP_CONNECTOR_ALLOW_HTTP is true`)
	_, err := runRequest(t, a, get(srv.URL))
	ae := appErr(t, err)
	require.Equal(t, httpcaller.ErrorTypeInvalidRequest, ae.Type())
	require.True(t, ae.NonRetryable())
	require.Zero(t, hits.Load(), "not sent")

	a.allowHTTP = true
	_, err = runRequest(t, a, get(srv.URL))
	require.NoError(t, err)
	require.Equal(t, int32(1), hits.Load())
}

func TestRequest_HTTPToATLSHostRefused(t *testing.T) {
	certs := testcerts.New(t)
	srv, hits := countingServer(t, http.StatusOK, "ok")
	a := newWithTLS(t, map[string]TLS{"INTERNAL": setup(t, tlsfiles.Files{ServerCA: certs.CA}, "127.0.0.1")})

	require.ErrorContains(t, a.CheckTLS(srv.URL), `"127.0.0.1" has a TLS setup (HTTP_CONNECTOR_TLS_INTERNAL_DOMAINS), so requests to it must use https`)
	_, err := runRequest(t, a, get(srv.URL))
	ae := appErr(t, err)
	require.Equal(t, httpcaller.ErrorTypeInvalidRequest, ae.Type())
	require.True(t, ae.NonRetryable())
	require.Zero(t, hits.Load(), "not sent")
}

func TestRequest_RedirectToHTTPOnATLSHostRefused(t *testing.T) {
	certs := testcerts.New(t)
	target, hits := countingServer(t, http.StatusOK, "ok")
	from := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound) // http://127.0.0.1:...
	}))
	t.Cleanup(from.Close)
	a := newWithTLS(t, map[string]TLS{"INTERNAL": setup(t, tlsfiles.Files{ServerCA: certs.CA}, "127.0.0.1")})

	_, err := runRequest(t, a, get(strings.Replace(from.URL, "127.0.0.1", "localhost", 1)))
	ae := appErr(t, err)
	require.Equal(t, httpcaller.ErrorTypeRedirectRefused, ae.Type())
	require.ErrorContains(t, err, "must use https")
	require.Zero(t, hits.Load(), "not followed")
}

func TestReadTLS(t *testing.T) {
	certs := testcerts.New(t)
	p := TLSEnvPrefix
	got, err := readTLS(settings.Map{
		p + "A" + TLSDomainsSuffix:    "internal.example.com, !public.internal.example.com",
		p + "A" + TLSServerCASuffix:   certs.CA,
		p + "B" + TLSDomainsSuffix:    "mtls.example.com",
		p + "B" + TLSClientCertSuffix: certs.ClientCert,
		p + "B" + TLSClientKeySuffix:  certs.ClientKey,
	})
	require.NoError(t, err)
	require.Equal(t, []string{"internal.example.com", "!public.internal.example.com"}, got["A"].Domains)
	require.NotNil(t, got["A"].Config.RootCAs)
	require.Len(t, got["B"].Config.Certificates, 1)

	none, err := readTLS(settings.Map{})
	require.NoError(t, err)
	require.Empty(t, none)
}

// Every problem is reported at once, naming variables.
func TestReadTLS_Problems(t *testing.T) {
	certs := testcerts.New(t)
	p := TLSEnvPrefix
	_, err := readTLS(settings.Map{
		p + "NOHOSTS" + TLSServerCASuffix: certs.CA,
		p + "NOFILES" + TLSDomainsSuffix:  "a.example.com",
		p + "ANY" + TLSDomainsSuffix:      DisableAllowlist,
		p + "ANY" + TLSServerCASuffix:     certs.CA,
		p + "HALF" + TLSDomainsSuffix:     "b.example.com",
		p + "HALF" + TLSClientCertSuffix:  certs.ClientCert,
		p + "BADLIST" + TLSDomainsSuffix:  "https://c.example.com",
		p + "BADLIST" + TLSServerCASuffix: certs.CA,
		p + "ONE" + TLSDomainsSuffix:      "shared.example.com",
		p + "ONE" + TLSServerCASuffix:     certs.CA,
		p + "TWO" + TLSDomainsSuffix:      "shared.example.com",
		p + "TWO" + TLSServerCASuffix:     certs.CA,
		p + "MISSING" + TLSDomainsSuffix:  "d.example.com",
		p + "MISSING" + TLSServerCASuffix: "/no/such/ca.pem",
	})
	require.ErrorContains(t, err, "HTTP_CONNECTOR_TLS_NOHOSTS needs HTTP_CONNECTOR_TLS_NOHOSTS_DOMAINS")
	require.ErrorContains(t, err, "HTTP_CONNECTOR_TLS_NOFILES has no files")
	require.ErrorContains(t, err, `HTTP_CONNECTOR_TLS_ANY_DOMAINS can't be "DISABLE ALLOWLIST"`)
	require.ErrorContains(t, err, "HTTP_CONNECTOR_TLS_HALF: a client certificate needs its private key too")
	require.ErrorContains(t, err, "HTTP_CONNECTOR_TLS_BADLIST_DOMAINS must be a comma-separated list of domains")
	require.ErrorContains(t, err, `"shared.example.com" is on both HTTP_CONNECTOR_TLS_ONE_DOMAINS and HTTP_CONNECTOR_TLS_TWO_DOMAINS`)
	require.ErrorContains(t, err, "HTTP_CONNECTOR_TLS_MISSING: read the server CA certificate")
}

func TestReadTLS_SameExclusionTwiceIsFine(t *testing.T) {
	certs := testcerts.New(t)
	p := TLSEnvPrefix
	_, err := readTLS(settings.Map{
		p + "A" + TLSDomainsSuffix:  "a.example.com, !x.a.example.com",
		p + "A" + TLSServerCASuffix: certs.CA,
		p + "B" + TLSDomainsSuffix:  "example.com, !x.a.example.com",
		p + "B" + TLSServerCASuffix: certs.CA,
	})
	require.NoError(t, err)
}

func TestDescribe_TLSSetups(t *testing.T) {
	certs := testcerts.New(t)
	a := newWithTLS(t, map[string]TLS{
		"CA":   setup(t, tlsfiles.Files{ServerCA: certs.CA}, "internal.example.com"),
		"MTLS": setup(t, tlsfiles.Files{ClientCert: certs.ClientCert, ClientKey: certs.ClientKey}, "mtls.example.com"),
	})
	lines := a.Describe()
	require.Contains(t, lines, "TLS setup HTTP_CONNECTOR_TLS_CA, for internal.example.com: its own CA, no client certificate")
	require.Contains(t, lines, "TLS setup HTTP_CONNECTOR_TLS_MTLS, for mtls.example.com: the system's certificate authorities, a client certificate (mTLS)")
}
