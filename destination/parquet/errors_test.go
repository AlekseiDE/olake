package parquet

import (
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/utils/errs"
)

func TestClassify(t *testing.T) {
	wrongSecret := s3Config(destinationtest.NewS3Bucket(t))
	wrongSecret.SecretKey = "wrong"
	checkErr := (&Parquet{config: wrongSecret}).Check(t.Context())
	readOnly := t.TempDir()
	require.NoError(t, os.Chmod(readOnly, 0o500))
	// TempDir's cleanup cannot remove a folder it may not write to.
	t.Cleanup(func() { require.NoError(t, os.Chmod(readOnly, 0o700)) })
	_, permissionErr := os.CreateTemp(readOnly, "*.parquet")
	_, missingErr := os.Open(filepath.Join(t.TempDir(), "missing.parquet"))
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	unknown := errors.New("something the writer never raises")
	diskFull := func(errno syscall.Errno) error {
		return &fs.PathError{Op: "write", Path: "/data/users/part.parquet", Err: errno}
	}
	statusAnswer := func(code string, status int) error {
		return awserr.NewRequestFailure(awserr.New(code, "answer", nil), status, "request-id")
	}
	vendor := func(category errs.Category, code string) errs.Failure {
		return errs.Failure{Category: category, ClassifiedBy: errs.ClassifiedByVendor, Code: code, Component: "parquet"}
	}
	stdlib := func(category errs.Category, code string) errs.Failure {
		return errs.Failure{Category: category, ClassifiedBy: errs.ClassifiedByStdlib, Code: code, Component: "parquet"}
	}
	shared := errs.Standard(refused)
	shared.Component = "parquet"
	testCases := []struct {
		name string
		err  error
		want errs.Failure
	}{
		{
			name: "a secret key the bucket does not accept is an auth failure",
			err:  checkErr,
			want: vendor(errs.AuthFailed, "SignatureDoesNotMatch"),
		},
		{
			name: "a code S3 names maps to its category",
			err:  awserr.New("NoSuchBucket", "answer", nil),
			want: vendor(errs.ObjectNotFound, "NoSuchBucket"),
		},
		{
			name: "an unknown code takes the status's category and keeps its name",
			err:  statusAnswer("NewCode", 503),
			want: vendor(errs.NetworkUnreachable, "NewCode"),
		},
		{
			name: "a bodiless 401 is an auth failure",
			err:  statusAnswer("", 401),
			want: vendor(errs.AuthFailed, "http_401"),
		},
		{
			name: "a bodiless 403 is denied permission",
			err:  statusAnswer("", 403),
			want: vendor(errs.PermissionDenied, "http_403"),
		},
		{
			name: "a bodiless 404 is not found",
			err:  statusAnswer("", 404),
			want: vendor(errs.ObjectNotFound, "http_404"),
		},
		{
			name: "a bodiless 408 is a timeout",
			err:  statusAnswer("", 408),
			want: vendor(errs.Timeout, "http_408"),
		},
		{
			name: "a bodiless 429 is throttling",
			err:  statusAnswer("", 429),
			want: vendor(errs.ResourceExhausted, "http_429"),
		},
		{
			name: "an unknown code whose cause is an S3 error takes that error's answer",
			err:  awserr.New("RequestError", "send request failed", awserr.New("ExpiredToken", "answer", nil)),
			want: vendor(errs.AuthFailed, "ExpiredToken"),
		},
		{
			name: "an unknown code whose cause the shared rules know takes their answer",
			err:  awserr.New("RequestError", "send request failed", refused),
			want: shared,
		},
		{
			name: "an unknown code with a status and a cause that say nothing stays unclassified, naming the code",
			err:  awserr.NewRequestFailure(awserr.New("NewCode", "answer", unknown), 400, "request-id"),
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "NewCode",
				Component:    "parquet",
			},
		},
		{
			name: "a full disk is no space left",
			err:  diskFull(syscall.ENOSPC),
			want: stdlib(errs.ResourceExhausted, "no_space_left"),
		},
		{
			name: "a full quota is quota exceeded",
			err:  diskFull(syscall.EDQUOT),
			want: stdlib(errs.ResourceExhausted, "quota_exceeded"),
		},
		{
			name: "a process out of file handles has too many open files",
			err:  diskFull(syscall.EMFILE),
			want: stdlib(errs.ResourceExhausted, "too_many_open_files"),
		},
		{
			name: "a system out of file handles has too many open files",
			err:  diskFull(syscall.ENFILE),
			want: stdlib(errs.ResourceExhausted, "too_many_open_files"),
		},
		{
			name: "a read-only filesystem is denied permission",
			err:  diskFull(syscall.EROFS),
			want: stdlib(errs.PermissionDenied, "read_only_filesystem"),
		},
		{
			name: "a folder the writer may not write to is denied permission",
			err:  permissionErr,
			want: stdlib(errs.PermissionDenied, "permission_denied"),
		},
		{
			name: "a path that does not exist is a config error",
			err:  missingErr,
			want: stdlib(errs.ConfigInvalid, "path_not_found"),
		},
		{
			name: "a value the writer could not write is a write error",
			err:  destination.WriteFailure(errors.New("failed to write in parquet file")),
			want: errs.Failure{
				Category:     errs.DestinationWriteError,
				ClassifiedBy: errs.ClassifiedByPrecondition,
				Component:    "parquet",
			},
		},
		{
			name: "a write that failed on a full disk is no space left, not a write error",
			err:  destination.WriteFailure(diskFull(syscall.ENOSPC)),
			want: stdlib(errs.ResourceExhausted, "no_space_left"),
		},
		{
			name: "an error the writer does not raise is left to the shared rules",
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
