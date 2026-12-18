package utils_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/testutils/sshtest"
)

// bastionKey is an OpenSSH private key in PEM, plain and encrypted with bastionKeyPassphrase.
type bastionKey struct {
	public    ssh.PublicKey
	plain     string
	encrypted string
}

const bastionKeyPassphrase = "olake-passphrase"

func newBastionKey(t *testing.T) bastionKey {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	sshPublic, err := ssh.NewPublicKey(public)
	require.NoError(t, err)
	plain, err := ssh.MarshalPrivateKey(private, "")
	require.NoError(t, err)
	encrypted, err := ssh.MarshalPrivateKeyWithPassphrase(private, "", []byte(bastionKeyPassphrase))
	require.NoError(t, err)
	return bastionKey{
		public:    sshPublic,
		plain:     string(pem.EncodeToMemory(plain)),
		encrypted: string(pem.EncodeToMemory(encrypted)),
	}
}

// closedPort returns a local address nothing listens on, so a dial to it is refused.
func closedPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return port
}

func TestSSHConfigValidate(t *testing.T) {
	testCases := []struct {
		name    string
		config  utils.SSHConfig
		wantErr string
	}{
		{
			name: "password auth",
			config: utils.SSHConfig{
				Host:     "bastion",
				Port:     22,
				Username: "olake",
				Password: "secret",
			},
		},
		{
			name: "key auth",
			config: utils.SSHConfig{
				Host:       "bastion",
				Port:       65535,
				Username:   "olake",
				PrivateKey: "key",
			},
		},
		{
			name: "no host",
			config: utils.SSHConfig{
				Port:     22,
				Username: "olake",
				Password: "secret",
			},
			wantErr: "ssh host is required",
		},
		{
			name: "port zero",
			config: utils.SSHConfig{
				Host:     "bastion",
				Username: "olake",
				Password: "secret",
			},
			wantErr: "invalid ssh port number: must be between 1 and 65535",
		},
		{
			name: "port above 65535",
			config: utils.SSHConfig{
				Host:     "bastion",
				Port:     65536,
				Username: "olake",
				Password: "secret",
			},
			wantErr: "invalid ssh port number: must be between 1 and 65535",
		},
		{
			name: "no username",
			config: utils.SSHConfig{
				Host:     "bastion",
				Port:     22,
				Password: "secret",
			},
			wantErr: "ssh username is required",
		},
		{
			name: "neither key nor password",
			config: utils.SSHConfig{
				Host:     "bastion",
				Port:     22,
				Username: "olake",
			},
			wantErr: "private key or password is required",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.config.Validate()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

func TestSSHConfigSetupSSHConnection(t *testing.T) {
	key := newBastionKey(t)
	testCases := []struct {
		name         string
		config       func(t *testing.T) *utils.SSHConfig
		wantCategory errs.Category
		wantCode     string
	}{
		{
			name: "logs in to the bastion with a password",
			config: func(t *testing.T) *utils.SSHConfig {
				return sshtest.Bastion(t)
			},
		},
		{
			name: "falls back to the password when the bastion takes no key",
			config: func(t *testing.T) *utils.SSHConfig {
				config := sshtest.Bastion(t)
				config.PrivateKey = key.plain
				return config
			},
		},
		{
			name: "an invalid config",
			config: func(*testing.T) *utils.SSHConfig {
				return &utils.SSHConfig{Port: 22, Username: "olake", Password: "secret"}
			},
			wantCategory: errs.ConfigInvalid,
			wantCode:     "ssh.config_invalid",
		},
		{
			name: "an unparsable private key",
			config: func(*testing.T) *utils.SSHConfig {
				return &utils.SSHConfig{Host: "127.0.0.1", Port: 22, Username: "olake", PrivateKey: "not a key"}
			},
			wantCategory: errs.SSHTunnelFailed,
			wantCode:     "ssh.private_key_invalid",
		},
		{
			name: "a bastion that refuses the connection",
			config: func(t *testing.T) *utils.SSHConfig {
				return &utils.SSHConfig{Host: "127.0.0.1", Port: closedPort(t), Username: "olake", Password: "secret"}
			},
			wantCategory: errs.SSHTunnelFailed,
			wantCode:     "ssh.unreachable",
		},
		{
			name: "a wrong password",
			config: func(t *testing.T) *utils.SSHConfig {
				config := sshtest.Bastion(t)
				config.Password = "wrong"
				return config
			},
			wantCategory: errs.SSHTunnelFailed,
			wantCode:     "ssh.dial_failed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, err := tc.config(t).SetupSSHConnection()
			if tc.wantCode == "" {
				require.NoError(t, err)
				require.NotNil(t, client)
				assert.NoError(t, client.Close())
				return
			}
			require.Error(t, err)
			assert.Nil(t, client)
			failure := errs.From(err)
			assert.Equal(t, tc.wantCategory, failure.Category)
			assert.Equal(t, tc.wantCode, failure.Code)
		})
	}
}

func TestParsePrivateKey(t *testing.T) {
	key := newBastionKey(t)
	testCases := []struct {
		name       string
		pemText    string
		passphrase string
		wantErr    string
	}{
		{
			name:    "an unencrypted key",
			pemText: key.plain,
		},
		{
			name:       "an encrypted key with its passphrase",
			pemText:    key.encrypted,
			passphrase: bastionKeyPassphrase,
		},
		{
			name:    "an encrypted key without a passphrase",
			pemText: key.encrypted,
			wantErr: "SSH private key appears encrypted, enter the passphrase",
		},
		{
			name:       "an encrypted key with a wrong passphrase",
			pemText:    key.encrypted,
			passphrase: "wrong",
			wantErr:    "decryption password incorrect",
		},
		{
			name:    "text that is not a key",
			pemText: "not a key",
			wantErr: "no key found",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			signer, err := utils.ParsePrivateKey(tc.pemText, tc.passphrase)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, signer)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, key.public.Marshal(), signer.PublicKey().Marshal())
		})
	}
}

// pingAcross sends four bytes from writer to reader, failing the test if either side errors.
func pingAcross(t *testing.T, writer, reader net.Conn) {
	t.Helper()
	sent := make(chan error, 1)
	go func() {
		_, err := writer.Write([]byte("ping"))
		if err != nil {
			// A failed write must not leave the reader waiting for bytes that never come.
			_ = writer.Close()
		}
		sent <- err
	}()
	got := make([]byte, 4)
	_, err := io.ReadFull(reader, got)
	require.NoError(t, err)
	require.NoError(t, <-sent)
	assert.Equal(t, "ping", string(got))
}

// deadlineCases are the deadlines a NoDeadlineConn ignores; one already passed would fail any I/O if applied.
var deadlineCases = []struct {
	name     string
	deadline time.Time
}{
	{
		name:     "a deadline that already passed",
		deadline: time.Now().Add(-time.Hour),
	},
	{
		name:     "a deadline in the future",
		deadline: time.Now().Add(time.Hour),
	},
}

func TestNoDeadlineConnSetDeadline(t *testing.T) {
	for _, tc := range deadlineCases {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			conn := &utils.NoDeadlineConn{Conn: client}

			require.NoError(t, conn.SetDeadline(tc.deadline))
			pingAcross(t, server, conn)
			pingAcross(t, conn, server)
		})
	}
}

func TestNoDeadlineConnSetReadDeadline(t *testing.T) {
	for _, tc := range deadlineCases {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			conn := &utils.NoDeadlineConn{Conn: client}

			require.NoError(t, conn.SetReadDeadline(tc.deadline))
			pingAcross(t, server, conn)
		})
	}
}

func TestNoDeadlineConnSetWriteDeadline(t *testing.T) {
	for _, tc := range deadlineCases {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			conn := &utils.NoDeadlineConn{Conn: client}

			require.NoError(t, conn.SetWriteDeadline(tc.deadline))
			pingAcross(t, conn, server)
		})
	}
}

func TestConnWithCustomDeadlineSupport(t *testing.T) {
	testCases := []struct {
		name    string
		nilConn bool
		wantErr string
	}{
		{
			name: "wraps a connection so deadlines are ignored",
		},
		{
			name:    "a nil connection",
			nilConn: true,
			wantErr: "connection is nil",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			conn := net.Conn(client)
			if tc.nilConn {
				conn = nil
			}

			wrapped, err := utils.ConnWithCustomDeadlineSupport(conn)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				assert.Nil(t, wrapped)
				return
			}
			require.NoError(t, err)
			require.NoError(t, wrapped.SetDeadline(time.Now().Add(-time.Hour)))
			pingAcross(t, server, wrapped)
		})
	}
}
