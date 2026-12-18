package driver

import (
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	pq "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/s3/internal/pkg/parser"
	"github.com/datazip-inc/olake/pkg/objstorage"
	"github.com/datazip-inc/olake/utils/errs"
)

// s3Answer is the error the S3 SDK returns for a response with a status, and the API code its body named, if any.
func s3Answer(status int, code string) error {
	return &smithy.OperationError{ServiceID: "S3", OperationName: "GetObject", Err: &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
		Err:      &smithy.GenericAPIError{Code: code, Message: "answer"},
	}}
}

func TestClassify(t *testing.T) {
	config, _ := sourceFolder(t, FormatCSV, nil)
	wrongSecret, noBucket := *config, *config
	wrongSecret.SecretAccessKey = "wrong"
	noBucket.BucketName = "olake-ut-bucket-that-does-not-exist"
	_, csvErr := csv.NewReader(strings.NewReader("a,b\n1\n")).ReadAll()
	var object map[string]any
	jsonSyntaxErr := json.Unmarshal([]byte("{"), &object)
	var number int
	jsonTypeErr := json.Unmarshal([]byte(`"x"`), &number)
	_, gzipErr := gzip.NewReader(strings.NewReader("this is not a gzip stream"))
	unknown := errors.New("something S3 never says")
	vendor := func(category errs.Category, code string) errs.Failure {
		return errs.Failure{Category: category, ClassifiedBy: errs.ClassifiedByVendor, Code: code, Component: "s3"}
	}
	testCases := []struct {
		name string
		err  error
		want errs.Failure
	}{
		{
			name: "a secret key the bucket does not accept is denied permission",
			err:  (&S3{config: &wrongSecret}).Setup(t.Context()),
			want: vendor(errs.PermissionDenied, "Forbidden"),
		},
		{
			name: "a bucket that does not exist is not found",
			err:  (&S3{config: &noBucket}).Setup(t.Context()),
			want: vendor(errs.ObjectNotFound, "NotFound"),
		},
		{
			name: "a code S3 names outranks the status",
			err:  s3Answer(http.StatusServiceUnavailable, "SlowDown"),
			want: vendor(errs.ResourceExhausted, "SlowDown"),
		},
		{
			name: "an unknown code takes the status's category and keeps its name",
			err:  s3Answer(http.StatusTooManyRequests, "NewThrottle"),
			want: vendor(errs.ResourceExhausted, "NewThrottle"),
		},
		{
			name: "a bodiless 401 is an auth failure",
			err:  s3Answer(http.StatusUnauthorized, ""),
			want: vendor(errs.AuthFailed, "http_401"),
		},
		{
			name: "a bodiless 403 is denied permission",
			err:  s3Answer(http.StatusForbidden, ""),
			want: vendor(errs.PermissionDenied, "http_403"),
		},
		{
			name: "a bodiless 404 is not found",
			err:  s3Answer(http.StatusNotFound, ""),
			want: vendor(errs.ObjectNotFound, "http_404"),
		},
		{
			name: "a bodiless 408 is a timeout",
			err:  s3Answer(http.StatusRequestTimeout, ""),
			want: vendor(errs.Timeout, "http_408"),
		},
		{
			name: "a bodiless 429 is throttling",
			err:  s3Answer(http.StatusTooManyRequests, ""),
			want: vendor(errs.ResourceExhausted, "http_429"),
		},
		{
			name: "a bodiless server error is an unreachable service",
			err:  s3Answer(http.StatusBadGateway, ""),
			want: vendor(errs.NetworkUnreachable, "http_502"),
		},
		{
			name: "an unknown code with a status that says nothing stays unclassified, naming the code",
			err:  s3Answer(http.StatusBadRequest, "NewCode"),
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "NewCode",
				Component:    "s3",
			},
		},
		{
			name: "a CSV row that does not parse is a read error",
			err:  fmt.Errorf("failed to process file: %w", csvErr),
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "JSON that does not parse is a read error",
			err:  jsonSyntaxErr,
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "a JSON value of the wrong type is a read error",
			err:  jsonTypeErr,
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "a gzip file without a gzip header is a read error",
			err:  gzipErr,
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "a corrupted Parquet page is a read error",
			err:  fmt.Errorf("failed to read page: %w", pq.ErrCorrupted),
			want: vendor(errs.SourceReadError, ""),
		},
		{
			name: "a Parquet value that does not fit its column's type is an unsupported schema",
			err: &pq.ConvertError{
				Path: []string{"id"},
				From: pq.String(),
				To:   pq.Int(32),
			},
			want: vendor(errs.SchemaUnsupported, ""),
		},
		{
			name: "a failure decoding a file the decoder did not type is a read error",
			err:  parser.DecodeFailure(io.ErrUnexpectedEOF),
			want: errs.Failure{
				Category:     errs.SourceReadError,
				ClassifiedBy: errs.ClassifiedByPrecondition,
				Component:    "s3",
			},
		},
		{
			name: "an object the store reports missing without an API code is not found",
			err:  fmt.Errorf("%w: %w", objstorage.ErrNotFound, errors.New("key is gone")),
			want: vendor(errs.ObjectNotFound, "object_not_found"),
		},
		{
			name: "an error S3 does not raise is left to the shared rules",
			err:  unknown,
			want: errs.Standard(unknown),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, errs.From(errs.Classify(tc.err)))
		})
	}
}
