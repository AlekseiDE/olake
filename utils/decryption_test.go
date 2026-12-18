package utils

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sealedConfig encrypts plaintext in the form Decrypt reads: AES-GCM under SHA-256 of the key, the nonce
// ahead of the ciphertext, base64 inside a JSON string.
func sealedConfig(t *testing.T, key, plaintext string) string {
	t.Helper()
	hash := sha256.Sum256([]byte(key))
	block, err := aes.NewCipher(hash[:])
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(block)
	require.NoError(t, err)
	nonce := make([]byte, gcm.NonceSize())
	for i := range nonce {
		nonce[i] = byte(i + 1)
	}
	sealed, err := json.Marshal(base64.StdEncoding.EncodeToString(gcm.Seal(nonce, nonce, []byte(plaintext), nil)))
	require.NoError(t, err)
	return string(sealed)
}

// encryptionKey sets the job's encryption key until the test ends.
func encryptionKey(t *testing.T, key string) {
	t.Helper()
	previous := viper.Get(constants.EncryptionKey)
	viper.Set(constants.EncryptionKey, key)
	t.Cleanup(func() { viper.Set(constants.EncryptionKey, previous) })
}

func TestDecrypt(t *testing.T) {
	const config = `{"host":"db.internal","password":"hunter2"}`

	testCases := []struct {
		name    string
		key     string
		input   string
		want    string
		wantErr string
	}{
		{
			name:  "a config sealed with the key opens",
			key:   "s3cr3t",
			input: sealedConfig(t, "s3cr3t", config),
			want:  config,
		},
		{
			name:  "without a key the text passes through as it is",
			input: config,
			want:  config,
		},
		{
			name:    "an empty input is refused",
			key:     "s3cr3t",
			input:   "  ",
			wantErr: "cannot decrypt empty or whitespace-only input",
		},
		{
			name:    "a config that is not a JSON string is refused",
			key:     "s3cr3t",
			input:   config,
			wantErr: "failed to unmarshal JSON string",
		},
		{
			name:    "a payload that is not base64 is refused",
			key:     "s3cr3t",
			input:   `"%%%"`,
			wantErr: "failed to decode base64 data",
		},
		{
			name:    "a payload shorter than a nonce is refused",
			key:     "s3cr3t",
			input:   `"AAAA"`,
			wantErr: "ciphertext too short",
		},
		{
			name:    "a config sealed with another key does not open",
			key:     "s3cr3t",
			input:   sealedConfig(t, "an0ther", config),
			wantErr: "failed to decrypt",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			encryptionKey(t, tc.key)

			got, err := Decrypt(tc.input)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Empty(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
