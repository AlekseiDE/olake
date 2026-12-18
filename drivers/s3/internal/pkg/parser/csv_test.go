package parser

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errWriterClosed is what a record callback returns when the destination stops taking records.
var errWriterClosed = errors.New("writer closed")

func TestInferColumnType_TimestampDetection(t *testing.T) {
	tests := []struct {
		name         string
		sampleRows   [][]string
		columnIndex  int
		expectedType types.DataType
		description  string
	}{
		{
			name: "timestamp with millisecond precision",
			sampleRows: [][]string{
				{"2024-01-15 10:30:45.123"},
				{"2024-01-16 11:31:46.456"},
			},
			columnIndex:  0,
			expectedType: types.TimestampMilli,
			description:  "Should detect TimestampMilli for timestamps with millisecond precision",
		},
		{
			name: "timestamp with microsecond precision",
			sampleRows: [][]string{
				{"2024-01-15 10:30:45.123456"},
				{"2024-01-16 11:31:46.789012"},
			},
			columnIndex:  0,
			expectedType: types.TimestampMicro,
			description:  "Should detect TimestampMicro for timestamps with microsecond precision",
		},
		{
			name: "timestamp with nanosecond precision",
			sampleRows: [][]string{
				{"2024-01-15T10:30:45.123456789Z"},
				{"2024-01-16T11:31:46.987654321Z"},
			},
			columnIndex:  0,
			expectedType: types.TimestampNano,
			description:  "Should detect TimestampNano for timestamps with nanosecond precision",
		},
		{
			name: "timestamp without time precision",
			sampleRows: [][]string{
				{"2024-01-15"},
				{"2024-01-16"},
			},
			columnIndex:  0,
			expectedType: types.Timestamp, // TypeFromValue returns Timestamp when nanos == 0
			description:  "Should return Timestamp when date has no time precision",
		},
		{
			name: "mixed types should not be timestamp",
			sampleRows: [][]string{
				{"2024-01-15"},
				{"not a date"},
			},
			columnIndex:  0,
			expectedType: types.String,
			description:  "Should fall back to String when not all values are timestamps",
		},
		{
			name: "integer values treated as float",
			sampleRows: [][]string{
				{"123"},
				{"456"},
				{"789"},
			},
			columnIndex:  0,
			expectedType: types.Float64,
			description:  "Should detect Float64 for integer values when type inference was updated",
		},
		{
			name: "float values",
			sampleRows: [][]string{
				{"123.45"},
				{"456.78"},
				{"789.12"},
			},
			columnIndex:  0,
			expectedType: types.Float64,
			description:  "Should detect Float64 for float values",
		},
		{
			name: "boolean values",
			sampleRows: [][]string{
				{"true"},
				{"false"},
				{"TRUE"},
			},
			columnIndex:  0,
			expectedType: types.Bool,
			description:  "Should detect Bool for boolean values",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := inferColumnType(tt.sampleRows, tt.columnIndex)
			assert.Equal(t, tt.expectedType, result, tt.description)
		})
	}
}

func TestConvertValue_Int32Int64(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		fieldType   types.DataType
		expected    interface{}
		expectError bool
		description string
	}{
		{
			name:        "Int32 conversion",
			value:       "12345",
			fieldType:   types.Int32,
			expected:    int32(12345),
			expectError: false,
			description: "Should convert string to int32",
		},
		{
			name:        "Int64 conversion",
			value:       "9223372036854775807",
			fieldType:   types.Int64,
			expected:    int64(9223372036854775807),
			expectError: false,
			description: "Should convert string to int64",
		},
		{
			name:        "Int32 out of range",
			value:       "2147483648", // Max int32 + 1
			fieldType:   types.Int32,
			expected:    nil,
			expectError: true,
			description: "Should error when value exceeds int32 range",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := convertValue(tt.value, tt.fieldType)
			if tt.expectError {
				assert.Error(t, err, tt.description)
			} else {
				assert.NoError(t, err, tt.description)
				assert.Equal(t, tt.expected, result, tt.description)
				// Verify the actual type
				switch tt.fieldType {
				case types.Int32:
					_, ok := result.(int32)
					assert.True(t, ok, "Result should be int32 type")
				case types.Int64:
					_, ok := result.(int64)
					assert.True(t, ok, "Result should be int64 type")
				}
			}
		})
	}
}

func TestConvertValue_Float32Float64(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		fieldType   types.DataType
		expected    interface{}
		expectError bool
		description string
	}{
		{
			name:        "Float32 conversion",
			value:       "123.456",
			fieldType:   types.Float32,
			expected:    float32(123.456),
			expectError: false,
			description: "Should convert string to float32",
		},
		{
			name:        "Float64 conversion",
			value:       "123.456789012345",
			fieldType:   types.Float64,
			expected:    float64(123.456789012345),
			expectError: false,
			description: "Should convert string to float64",
		},
		{
			name:        "Float32 precision",
			value:       "3.14159",
			fieldType:   types.Float32,
			expected:    float32(3.14159),
			expectError: false,
			description: "Should handle float32 precision correctly",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := convertValue(tt.value, tt.fieldType)
			if tt.expectError {
				assert.Error(t, err, tt.description)
			} else {
				assert.NoError(t, err, tt.description)
				// Use approximate comparison for floats
				switch tt.fieldType {
				case types.Float32:
					assert.InDelta(t, tt.expected.(float32), result.(float32), 0.0001, tt.description)
					_, ok := result.(float32)
					assert.True(t, ok, "Result should be float32 type")
				case types.Float64:
					assert.InDelta(t, tt.expected.(float64), result.(float64), 0.0000001, tt.description)
					_, ok := result.(float64)
					assert.True(t, ok, "Result should be float64 type")
				}
			}
		})
	}
}

func TestConvertValue_Timestamp(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		fieldType   types.DataType
		expectError bool
		description string
	}{
		{
			name:        "Timestamp conversion - ISO format",
			value:       "2024-01-15T10:30:45Z",
			fieldType:   types.Timestamp,
			expectError: false,
			description: "Should convert ISO timestamp string to time.Time",
		},
		{
			name:        "TimestampMilli conversion",
			value:       "2024-01-15 10:30:45.123",
			fieldType:   types.TimestampMilli,
			expectError: false,
			description: "Should convert timestamp with milliseconds",
		},
		{
			name:        "TimestampMicro conversion",
			value:       "2024-01-15 10:30:45.123456",
			fieldType:   types.TimestampMicro,
			expectError: false,
			description: "Should convert timestamp with microseconds",
		},
		{
			name:        "TimestampNano conversion",
			value:       "2024-01-15T10:30:45.123456789Z",
			fieldType:   types.TimestampNano,
			expectError: false,
			description: "Should convert timestamp with nanoseconds",
		},
		{
			name:        "Invalid timestamp",
			value:       "not a timestamp",
			fieldType:   types.Timestamp,
			expectError: true,
			description: "Should error on invalid timestamp format",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := convertValue(tt.value, tt.fieldType)
			if tt.expectError {
				assert.Error(t, err, tt.description)
			} else {
				assert.NoError(t, err, tt.description)
				_, ok := result.(time.Time)
				assert.True(t, ok, "Result should be time.Time type")
			}
		})
	}
}

func TestConvertValue_ObjectArray(t *testing.T) {
	tests := []struct {
		name        string
		value       string
		fieldType   types.DataType
		expectError bool
		checkType   func(interface{}) bool
		description string
	}{
		{
			name:        "Object conversion - valid JSON",
			value:       `{"key": "value", "number": 123}`,
			fieldType:   types.Object,
			expectError: false,
			checkType: func(v interface{}) bool {
				_, ok := v.(map[string]interface{})
				return ok
			},
			description: "Should convert valid JSON object string to map",
		},
		{
			name:        "Object conversion - invalid JSON",
			value:       `{invalid json}`,
			fieldType:   types.Object,
			expectError: false, // Should not error, but return as string
			checkType: func(v interface{}) bool {
				_, ok := v.(string)
				return ok
			},
			description: "Should return as string when JSON parsing fails",
		},
		{
			name:        "Array conversion - valid JSON",
			value:       `[1, 2, 3, "four"]`,
			fieldType:   types.Array,
			expectError: false,
			checkType: func(v interface{}) bool {
				_, ok := v.([]interface{})
				return ok
			},
			description: "Should convert valid JSON array string to slice",
		},
		{
			name:        "Array conversion - invalid JSON",
			value:       `[invalid json`,
			fieldType:   types.Array,
			expectError: false, // Should not error, but return as string
			checkType: func(v interface{}) bool {
				_, ok := v.(string)
				return ok
			},
			description: "Should return as string when JSON parsing fails",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := convertValue(tt.value, tt.fieldType)
			if tt.expectError {
				assert.Error(t, err, tt.description)
			} else {
				assert.NoError(t, err, tt.description)
				assert.True(t, tt.checkType(result), tt.description)
			}
		})
	}
}

func TestCSVParser_InferSchema_WithTimestamps(t *testing.T) {
	csvData := `id,name,created_at,price
1,Alice,2024-01-15 10:30:45.123456,99.99
2,Bob,2024-01-16 11:31:46.789012,149.50
3,Charlie,2024-01-17 12:32:47.345678,79.99`

	config := CSVConfig{
		Delimiter: ",",
		HasHeader: true,
		SkipRows:  0,
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewCSVParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(csvData)

	result, err := parser.InferSchema(ctx, reader)
	require.NoError(t, err)

	// Check that timestamp was detected
	fieldType, err := result.Schema.GetType("created_at")
	require.NoError(t, err)
	assert.Contains(t, []types.DataType{
		types.Timestamp,
		types.TimestampMilli,
		types.TimestampMicro,
		types.TimestampNano,
	}, fieldType, "created_at should be detected as a timestamp type")

	// Check that float was detected
	fieldType, err = result.Schema.GetType("price")
	require.NoError(t, err)
	assert.Equal(t, types.Float64, fieldType, "price should be detected as Float64")
}

func TestCSVParser_StreamRecords_TypeConversion(t *testing.T) {
	csvData := `id,name,age,score,is_active
1,Alice,25,95.5,true
2,Bob,30,87.25,false`

	config := CSVConfig{
		Delimiter: ",",
		HasHeader: true,
		SkipRows:  0,
	}

	stream := types.NewStream("test", "test", nil)
	stream.UpsertField("id", types.Int64, true, false)
	stream.UpsertField("name", types.String, true, false)
	stream.UpsertField("age", types.Int32, true, false)
	stream.UpsertField("score", types.Float32, true, false)
	stream.UpsertField("is_active", types.Bool, true, false)

	parser := NewCSVParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(csvData)

	records := []map[string]any{}
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}

	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 2)

	// Check first record
	firstRecord := records[0]
	assert.IsType(t, int64(0), firstRecord["id"], "id should be int64")
	assert.IsType(t, int32(0), firstRecord["age"], "age should be int32")
	assert.IsType(t, float32(0), firstRecord["score"], "score should be float32")
	assert.IsType(t, false, firstRecord["is_active"], "is_active should be bool")
}

func TestCSVParser_StreamRecords_ColumnMissingFromSchema(t *testing.T) {
	csvData := `id,name,new_col,amount,count,active,created
1,Alice,hello,42.5,100,true,2024-06-15T13:45:30Z
2,Bob,,,,,`

	config := CSVConfig{
		Delimiter: ",",
		HasHeader: true,
		SkipRows:  0,
	}

	// new_col/amount/count/active/created are deliberately absent from the schema: columns
	// that appeared in the file after discover built it. Their cells are typed by inference
	// rather than forced to string, so the destination can evolve the real type.
	stream := types.NewStream("test", "test", nil)
	stream.UpsertField("id", types.Int64, true, false)
	stream.UpsertField("name", types.String, true, false)

	parser := NewCSVParser(config, stream)

	records := []map[string]any{}
	err := parser.StreamRecords(context.Background(), strings.NewReader(csvData), func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, records, 2)

	assert.Equal(t, "hello", records[0]["new_col"], "non-numeric unknown cell stays a string")
	assert.Equal(t, 42.5, records[0]["amount"], "numeric unknown cell is inferred as float64")
	assert.Equal(t, float64(100), records[0]["count"], "integer unknown cell is inferred as float64, matching sampled numeric columns")
	assert.Equal(t, true, records[0]["active"], "boolean unknown cell is inferred as bool")
	created, ok := records[0]["created"].(time.Time)
	require.True(t, ok, "timestamp unknown cell is inferred as time.Time, got %T", records[0]["created"])
	assert.True(t, created.Equal(time.Date(2024, 6, 15, 13, 45, 30, 0, time.UTC)), "created instant matches, got %s", created)

	assert.Nil(t, records[1]["new_col"], "empty cell of an unknown column is null")
	assert.Nil(t, records[1]["amount"], "empty numeric unknown cell is null")
	assert.Nil(t, records[1]["active"], "empty boolean unknown cell is null")
	assert.Nil(t, records[1]["created"], "empty timestamp unknown cell is null")
}

func TestCSVParserInferSchema(t *testing.T) {
	testCases := []struct {
		name    string
		config  CSVConfig
		input   string
		want    map[string]types.DataType
		wantErr string
	}{
		{
			name:   "the header names the columns and the sampled rows type them",
			config: CSVConfig{Delimiter: ",", HasHeader: true},
			input:  "id,name,active\n1,Alice,true\n2,Bob,false\n",
			want:   map[string]types.DataType{"id": types.Float64, "name": types.String, "active": types.Bool},
		},
		{
			name:   "skip_rows drops the rows above the header",
			config: CSVConfig{Delimiter: ",", HasHeader: true, SkipRows: 1},
			input:  "exported,2024-06-15\nid,name\n1,Alice\n",
			want:   map[string]types.DataType{"id": types.Float64, "name": types.String},
		},
		{
			name:    "skip_rows beyond the end of the file fails",
			config:  CSVConfig{Delimiter: ",", HasHeader: true, SkipRows: 2},
			input:   "id,name\n",
			wantErr: "failed to skip row 1",
		},
		{
			name:    "a file with no header row fails",
			config:  CSVConfig{Delimiter: ",", HasHeader: true},
			input:   "",
			wantErr: "failed to read CSV headers",
		},
		{
			name:   "without a header the columns are named by position",
			config: CSVConfig{Delimiter: ",", HasHeader: false},
			input:  "1,Alice\n2,Bob\n",
			want:   map[string]types.DataType{"column_0": types.Float64, "column_1": types.String},
		},
		{
			name:    "without a header an empty file fails",
			config:  CSVConfig{Delimiter: ",", HasHeader: false},
			input:   "",
			wantErr: "failed to read first CSV row",
		},
		{
			name:   "a header with no rows below it types every column as string",
			config: CSVConfig{Delimiter: ",", HasHeader: true},
			input:  "id,name\n",
			want:   map[string]types.DataType{"id": types.String, "name": types.String},
		},
		{
			name:   "a column whose samples are all empty or null is a string",
			config: CSVConfig{Delimiter: ",", HasHeader: true},
			input:  "id,note\n1,\n2,NULL\n",
			want:   map[string]types.DataType{"id": types.Float64, "note": types.String},
		},
		{
			name:   "an empty sample does not hide a timestamp column's precision",
			config: CSVConfig{Delimiter: ",", HasHeader: true},
			input:  "id,created\n1,\n2,2024-01-15 10:30:45.123\n",
			want:   map[string]types.DataType{"id": types.Float64, "created": types.TimestampMilli},
		},
		{
			name:   "sampling stops at a row whose field count differs from the header",
			config: CSVConfig{Delimiter: ",", HasHeader: true},
			input:  "id,flag\n1,true\n2\nx,maybe\n",
			want:   map[string]types.DataType{"id": types.Float64, "flag": types.Bool},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := types.NewStream("csv", "csv", nil)
			_, err := NewCSVParser(tc.config, stream).InferSchema(context.Background(), strings.NewReader(tc.input))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.True(t, IsDecodeFailure(err), "a decode error must carry the decode marker")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, columnTypes(t, stream))
		})
	}
}

func TestCSVParserStreamRecords(t *testing.T) {
	testCases := []struct {
		name        string
		config      CSVConfig
		schema      map[string]types.DataType
		input       string
		canceled    bool
		callbackErr error
		want        []map[string]any
		wantErr     string
	}{
		{
			name:   "the header keys each record and every cell takes its column's type",
			config: CSVConfig{Delimiter: ",", HasHeader: true},
			schema: map[string]types.DataType{"id": types.Int64, "name": types.String, "active": types.Bool, "score": types.Float64},
			input:  "id,name,active,score\n1,Alice,true,9.5\n2,Bob,false,7\n",
			want: []map[string]any{
				{"id": int64(1), "name": "Alice", "active": true, "score": 9.5},
				{"id": int64(2), "name": "Bob", "active": false, "score": float64(7)},
			},
		},
		{
			name:   "skip_rows drops the rows above the header",
			config: CSVConfig{Delimiter: ",", HasHeader: true, SkipRows: 1},
			schema: map[string]types.DataType{"id": types.Int64, "name": types.String},
			input:  "exported,2024-06-15\nid,name\n1,Alice\n",
			want:   []map[string]any{{"id": int64(1), "name": "Alice"}},
		},
		{
			name:    "skip_rows beyond the end of the file fails",
			config:  CSVConfig{Delimiter: ",", HasHeader: true, SkipRows: 2},
			input:   "id,name\n",
			wantErr: "failed to skip row 1",
		},
		{
			name:    "a file with no header row fails",
			config:  CSVConfig{Delimiter: ",", HasHeader: true},
			input:   "",
			wantErr: "failed to read CSV headers",
		},
		{
			name:   "without a header the first row is a record and the columns are named by position",
			config: CSVConfig{Delimiter: ",", HasHeader: false},
			schema: map[string]types.DataType{"column_0": types.Int64, "column_1": types.String},
			input:  "1,\n2,Bob\n",
			want: []map[string]any{
				{"column_0": int64(1), "column_1": nil},
				{"column_0": int64(2), "column_1": "Bob"},
			},
		},
		{
			name:    "without a header an empty file fails",
			config:  CSVConfig{Delimiter: ",", HasHeader: false},
			input:   "",
			wantErr: "failed to read first row",
		},
		{
			name:    "without a header a first-row cell that does not fit its column type fails",
			config:  CSVConfig{Delimiter: ",", HasHeader: false},
			schema:  map[string]types.DataType{"column_0": types.Int64},
			input:   "abc\n",
			wantErr: "failed to convert value for field column_0",
		},
		{
			name:        "without a header a callback error on the first row stops the stream",
			config:      CSVConfig{Delimiter: ",", HasHeader: false},
			input:       "1\n2\n",
			callbackErr: errWriterClosed,
			wantErr:     "failed to process first record: writer closed",
		},
		{
			name:     "a canceled context stops the stream before any row",
			config:   CSVConfig{Delimiter: ",", HasHeader: true},
			input:    "id\n1\n",
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
		{
			name:   "a row whose field count differs from the header is skipped",
			config: CSVConfig{Delimiter: ",", HasHeader: true},
			schema: map[string]types.DataType{"id": types.Int64, "name": types.String},
			input:  "id,name\n1,Alice\n2\n3,Carol\n",
			want: []map[string]any{
				{"id": int64(1), "name": "Alice"},
				{"id": int64(3), "name": "Carol"},
			},
		},
		{
			name:        "a callback error stops the stream",
			config:      CSVConfig{Delimiter: ",", HasHeader: true},
			input:       "id\n1\n",
			callbackErr: errWriterClosed,
			wantErr:     "failed to process record: writer closed",
		},
		{
			name:    "a float32 cell that is not a number fails the stream",
			config:  CSVConfig{Delimiter: ",", HasHeader: true},
			schema:  map[string]types.DataType{"ratio": types.Float32},
			input:   "ratio\nabc\n",
			wantErr: "failed to convert value for field ratio in row 0",
		},
		{
			name:    "a bool cell that is not a boolean fails the stream",
			config:  CSVConfig{Delimiter: ",", HasHeader: true},
			schema:  map[string]types.DataType{"ok": types.Bool},
			input:   "ok\nmaybe\n",
			wantErr: "failed to convert value for field ok in row 0",
		},
		{
			name:   "NaN and infinite floats are written as null",
			config: CSVConfig{Delimiter: ",", HasHeader: true},
			schema: map[string]types.DataType{"f32": types.Float32, "f64": types.Float64},
			input:  "f32,f64\nNaN,+Inf\n",
			want:   []map[string]any{{"f32": nil, "f64": nil}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := types.NewStream("csv", "csv", nil)
			for column, dataType := range tc.schema {
				stream.UpsertField(column, dataType, true, false)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			records, err := streamedRecords(ctx, NewCSVParser(tc.config, stream), strings.NewReader(tc.input), tc.callbackErr)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.True(t, IsDecodeFailure(err), "a decode error must carry the decode marker")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, records)
		})
	}
}

// columnTypes reads back every column the stream's schema holds, with its type.
func columnTypes(t *testing.T, stream *types.Stream) map[string]types.DataType {
	t.Helper()
	columns := map[string]types.DataType{}
	for _, column := range stream.Schema.ColumnNames() {
		dataType, err := stream.Schema.GetType(column)
		require.NoError(t, err)
		columns[column] = dataType
	}
	return columns
}

// streamedRecords returns the records StreamRecords handed to its callback. A non-nil
// callbackErr is what the callback returns for every record, standing in for a failing writer.
func streamedRecords(ctx context.Context, p Parser, reader io.Reader, callbackErr error) ([]map[string]any, error) {
	var records []map[string]any
	err := p.StreamRecords(ctx, reader, func(_ context.Context, record map[string]any) error {
		if callbackErr != nil {
			return callbackErr
		}
		records = append(records, record)
		return nil
	})
	return records, err
}
