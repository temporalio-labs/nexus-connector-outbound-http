package config

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-outbound-http/nexus-connector-shared/test/testcerts"
)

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
