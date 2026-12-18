package utils

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/datazip-inc/olake/utils/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var serial int64

// issue signs template with parent, or self-signs it when parent is nil.
func issue(t *testing.T, template, parent *x509.Certificate, parentKey *rsa.PrivateKey) (*x509.Certificate, *rsa.PrivateKey) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	if parent == nil {
		parent, parentKey = template, key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, parentKey)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert, key
}

func caTemplate(commonName string) *x509.Certificate {
	serial++
	return &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
}

func leafTemplate(commonName string) *x509.Certificate {
	serial++
	return &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: commonName},
		DNSNames:     []string{commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
}

func certPEM(cert *x509.Certificate) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
}

func TestBuildTLSConfig(t *testing.T) {
	ca, caKey := issue(t, caTemplate("root"), nil, nil)
	caPEM := certPEM(ca)
	leaf, _ := issue(t, leafTemplate("db.internal"), ca, caKey)
	intermediate, intermediateKey := issue(t, caTemplate("intermediate"), ca, caKey)
	chainedLeaf, _ := issue(t, leafTemplate("db.internal"), intermediate, intermediateKey)
	otherCA, otherCAKey := issue(t, caTemplate("other root"), nil, nil)
	foreignLeaf, _ := issue(t, leafTemplate("db.internal"), otherCA, otherCAKey)
	clientCert, clientKey := issue(t, leafTemplate("olake-client"), ca, caKey)
	_, otherClientKey := issue(t, leafTemplate("other-client"), ca, caKey)
	keyPEM := func(key *rsa.PrivateKey) string {
		return string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
	}
	verifyCA := &SSLConfig{Mode: SSLModeVerifyCA, ServerCA: caPEM}

	testCases := []struct {
		name                 string
		ssl                  *SSLConfig
		wantErr              string
		wantNil              bool
		wantSkipVerify       bool
		wantRootCAs          bool
		wantServerName       string
		wantVerifyConnection bool
		wantClientCerts      int
		// handshake hands peers to VerifyConnection, the closest a unit test gets to a real handshake
		handshake        bool
		peers            []*x509.Certificate
		wantHandshakeErr string
	}{
		{
			name:    "nil config disables tls",
			ssl:     nil,
			wantNil: true,
		},
		{
			name:    "disable mode disables tls",
			ssl:     &SSLConfig{Mode: SSLModeDisable},
			wantNil: true,
		},
		{
			name:           "require encrypts without verifying",
			ssl:            &SSLConfig{Mode: SSLModeRequire},
			wantSkipVerify: true,
		},
		{
			name:                 "verify-ca checks the chain but not the hostname",
			ssl:                  verifyCA,
			wantSkipVerify:       true,
			wantRootCAs:          true,
			wantVerifyConnection: true,
		},
		{
			name:           "verify-full checks the hostname",
			ssl:            &SSLConfig{Mode: SSLModeVerifyFull, ServerCA: caPEM},
			wantRootCAs:    true,
			wantServerName: "db.internal",
		},
		{
			name:    "missing server ca",
			ssl:     &SSLConfig{Mode: SSLModeVerifyCA},
			wantErr: "'ssl.server_ca' is required",
		},
		{
			name:    "malformed server ca",
			ssl:     &SSLConfig{Mode: SSLModeVerifyCA, ServerCA: "not a pem block"},
			wantErr: "'ssl.server_ca' is not a valid PEM encoded block",
		},
		{
			name:    "server ca that is not a certificate",
			ssl:     &SSLConfig{Mode: SSLModeVerifyCA, ServerCA: string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: []byte("nonsense")}))},
			wantErr: "must contain CERTIFICATE PEM blocks",
		},
		{
			name: "client certificate is loaded for mutual tls",
			ssl: &SSLConfig{
				Mode:       SSLModeVerifyCA,
				ServerCA:   caPEM,
				ClientCert: certPEM(clientCert),
				ClientKey:  keyPEM(clientKey),
			},
			wantSkipVerify:       true,
			wantRootCAs:          true,
			wantVerifyConnection: true,
			wantClientCerts:      1,
		},
		{
			name: "client certificate without its key is ignored",
			ssl: &SSLConfig{
				Mode:       SSLModeVerifyCA,
				ServerCA:   caPEM,
				ClientCert: certPEM(clientCert),
			},
			wantSkipVerify:       true,
			wantRootCAs:          true,
			wantVerifyConnection: true,
		},
		{
			name: "malformed client certificate",
			ssl: &SSLConfig{
				Mode:       SSLModeVerifyCA,
				ServerCA:   caPEM,
				ClientCert: "not a pem block",
				ClientKey:  "not a pem block either",
			},
			wantErr: "ssl.client_cert",
		},
		{
			name: "malformed client key",
			ssl: &SSLConfig{
				Mode:       SSLModeVerifyCA,
				ServerCA:   caPEM,
				ClientCert: certPEM(clientCert),
				ClientKey:  "not a pem block",
			},
			wantErr: "ssl.client_key",
		},
		{
			name: "client key belonging to another certificate",
			ssl: &SSLConfig{
				Mode:       SSLModeVerifyCA,
				ServerCA:   caPEM,
				ClientCert: certPEM(clientCert),
				ClientKey:  keyPEM(otherClientKey),
			},
			wantErr: "failed to load client certificate and key",
		},
		{
			name:                 "verify-ca handshake with a leaf signed by the configured ca",
			ssl:                  verifyCA,
			wantSkipVerify:       true,
			wantRootCAs:          true,
			wantVerifyConnection: true,
			handshake:            true,
			peers:                []*x509.Certificate{leaf},
		},
		{
			name:                 "verify-ca handshake with a leaf reaching the ca through an intermediate",
			ssl:                  verifyCA,
			wantSkipVerify:       true,
			wantRootCAs:          true,
			wantVerifyConnection: true,
			handshake:            true,
			peers:                []*x509.Certificate{chainedLeaf, intermediate},
		},
		{
			name:                 "verify-ca handshake with a leaf from an unrelated ca",
			ssl:                  verifyCA,
			wantSkipVerify:       true,
			wantRootCAs:          true,
			wantVerifyConnection: true,
			handshake:            true,
			peers:                []*x509.Certificate{foreignLeaf},
			wantHandshakeErr:     "failed to verify server certificate against CA",
		},
		{
			name:                 "verify-ca handshake with an intermediate but a leaf from an unrelated ca",
			ssl:                  verifyCA,
			wantSkipVerify:       true,
			wantRootCAs:          true,
			wantVerifyConnection: true,
			handshake:            true,
			peers:                []*x509.Certificate{foreignLeaf, intermediate},
			wantHandshakeErr:     "failed to verify server certificate against CA",
		},
		{
			name:                 "verify-ca handshake with no certificates offered",
			ssl:                  verifyCA,
			wantSkipVerify:       true,
			wantRootCAs:          true,
			wantVerifyConnection: true,
			handshake:            true,
			wantHandshakeErr:     "no server certificate provided",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := BuildTLSConfig("db.internal", tc.ssl)
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.wantNil {
				assert.Nil(t, cfg)
				return
			}
			require.NotNil(t, cfg)
			assert.Equal(t, uint16(tls.VersionTLS12), cfg.MinVersion)
			assert.Equal(t, tc.wantSkipVerify, cfg.InsecureSkipVerify)
			assert.Equal(t, tc.wantRootCAs, cfg.RootCAs != nil)
			assert.Equal(t, tc.wantServerName, cfg.ServerName)
			assert.Equal(t, tc.wantVerifyConnection, cfg.VerifyConnection != nil)
			assert.Len(t, cfg.Certificates, tc.wantClientCerts)
			if !tc.handshake {
				return
			}

			require.NotNil(t, cfg.VerifyConnection)
			err = cfg.VerifyConnection(tls.ConnectionState{PeerCertificates: tc.peers})
			if tc.wantHandshakeErr == "" {
				assert.NoError(t, err)
				return
			}
			if assert.Error(t, err) {
				assert.Contains(t, err.Error(), tc.wantHandshakeErr)
			}
		})
	}
}

func TestSSLCertSource(t *testing.T) {
	const (
		pemContent = "-----BEGIN CERTIFICATE-----\nZmFrZQ==\n-----END CERTIFICATE-----\n"
		otherPEM   = "-----BEGIN CERTIFICATE-----\nb3RoZXI=\n-----END CERTIFICATE-----\n"
	)

	writeCA := func(t *testing.T) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "ca.pem")
		require.NoError(t, os.WriteFile(p, []byte(pemContent), 0o600))
		return p
	}

	tests := []struct {
		name     string
		cfg      func(t *testing.T) *SSLConfig
		run      func(sc *SSLConfig) error // defaults to Validate
		wantCode string                    // empty means no error
		wantCA   string                    // expected sc.ServerCA after run
	}{
		{
			name: "file reads ok",
			cfg: func(t *testing.T) *SSLConfig {
				return &SSLConfig{Mode: SSLModeVerifyCA, CertSource: SSLCertSourcePath, ServerCAPath: writeCA(t)}
			},
			wantCA: pemContent,
		},
		{
			name: "missing file",
			cfg: func(t *testing.T) *SSLConfig {
				return &SSLConfig{
					Mode:         SSLModeVerifyCA,
					CertSource:   SSLCertSourcePath,
					ServerCAPath: filepath.Join(t.TempDir(), "missing.pem"),
				}
			},
			wantCode: codeSSLFileUnreadable,
		},
		{
			name: "inline and path both set with different content",
			cfg: func(t *testing.T) *SSLConfig {
				return &SSLConfig{
					Mode:         SSLModeVerifyCA,
					CertSource:   SSLCertSourcePath,
					ServerCA:     otherPEM,
					ServerCAPath: writeCA(t),
				}
			},
			wantCode: codeSSLCertSourceConflict,
			wantCA:   otherPEM, // inline value left untouched
		},
		{
			name: "Validate called twice",
			cfg: func(t *testing.T) *SSLConfig {
				return &SSLConfig{Mode: SSLModeVerifyCA, CertSource: SSLCertSourcePath, ServerCAPath: writeCA(t)}
			},
			run: func(sc *SSLConfig) error {
				if err := sc.Validate(); err != nil {
					return err
				}
				return sc.Validate() // inline now equals file content, must not conflict
			},
			wantCA: pemContent,
		},
		{
			name: "require mode with bad path passes",
			cfg: func(t *testing.T) *SSLConfig {
				return &SSLConfig{
					Mode:         SSLModeRequire,
					CertSource:   SSLCertSourcePath,
					ServerCAPath: filepath.Join(t.TempDir(), "missing.pem"),
				}
			},
		},
		{
			name: "invalid cert_source",
			cfg: func(t *testing.T) *SSLConfig {
				return &SSLConfig{Mode: SSLModeVerifyCA, CertSource: "bogus", ServerCAPath: writeCA(t)}
			},
			wantCode: codeSSLCertSourceInvalid,
		},
		{
			name: "invalid cert_source via ValidateCertSource",
			cfg: func(_ *testing.T) *SSLConfig {
				return &SSLConfig{CertSource: "bogus"}
			},
			run:      func(sc *SSLConfig) error { return sc.ValidateCertSource() },
			wantCode: codeSSLCertSourceInvalid,
		},
		{
			name: "LoadCertFiles missing file",
			cfg: func(t *testing.T) *SSLConfig {
				return &SSLConfig{CertSource: SSLCertSourcePath, ClientKeyPath: filepath.Join(t.TempDir(), "nope.key")}
			},
			run:      func(sc *SSLConfig) error { return sc.LoadCertFiles() },
			wantCode: codeSSLFileUnreadable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc := tt.cfg(t)
			run := tt.run
			if run == nil {
				run = func(sc *SSLConfig) error { return sc.Validate() }
			}
			err := run(sc)
			if tt.wantCode == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Equal(t, tt.wantCode, errs.From(err).Code)
			}
			require.Equal(t, tt.wantCA, sc.ServerCA)
		})
	}
}
