package parser

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestXMLParser_InferSchema_WholeDocument(t *testing.T) {
	xmlData := `<root>
	<id>1</id>
	<name>Alice</name>
	</root>`

	config := XMLConfig{
		RowIdentifier: "",
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	result, err := parser.InferSchema(ctx, reader)
	require.NoError(t, err)

	//whole document wrapped under root tag
	rootType, err := result.Schema.GetType("root")
	require.NoError(t, err)
	assert.Equal(t, types.Object, rootType, "root should be inferred as Map")
}

func TestXMLParser_InferSchema_RowIdentifier(t *testing.T) {
	xmlData := `<root>
	<order id="1001" status="NEW">
		<order_date>2024-08-01</order_date>
		<customer>
			<id>CUST_55</id>
			<name>Alice</name>
		</customer>
	</order>
	</root>`

	config := XMLConfig{
		RowIdentifier: "order",
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	result, err := parser.InferSchema(ctx, reader)
	require.NoError(t, err)

	//check attibutes
	idType, err := result.Schema.GetType("_id")
	require.NoError(t, err)
	assert.Equal(t, types.String, idType)

	statusType, err := result.Schema.GetType("_status")
	require.NoError(t, err)
	assert.Equal(t, types.String, statusType)

	// nested object is a JSON string, date leaf infers timestamp
	customerType, err := result.Schema.GetType("customer")
	require.NoError(t, err)
	assert.Equal(t, types.String, customerType)

	orderDateType, err := result.Schema.GetType("order_date")
	require.NoError(t, err)
	assert.Equal(t, types.Timestamp, orderDateType)
}

func TestXMLParser_InferSchema_EmptyFile(t *testing.T) {
	xmlData := `	`

	config := XMLConfig{
		RowIdentifier: "",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	//whitespace only fail discovery
	_, err := parser.InferSchema(ctx, reader)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "empty XML file")
}

func TestXMLParser_InferSchema_NoMatchingRowIdentifier(t *testing.T) {
	xmlData := `<root>
	<name>Alice</name>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	// row_identifier with no matching elements - no records
	_, err := parser.InferSchema(ctx, reader)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no records found")
}

func TestXMLParser_InferSchema_Attributes(t *testing.T) {
	xmlData := `<root>
	<item id="1" type="a">
		<title>orders</title>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	result, err := parser.InferSchema(ctx, reader)
	require.NoError(t, err)

	// Attributes become sibling fields alongside child
	idType, err := result.Schema.GetType("_id")
	require.NoError(t, err)
	assert.Equal(t, types.String, idType)

	statusType, err := result.Schema.GetType("_type")
	require.NoError(t, err)
	assert.Equal(t, types.String, statusType)

	titleType, err := result.Schema.GetType("title")
	require.NoError(t, err)
	assert.Equal(t, types.String, titleType)
}

func TestXMLParser_InferSchema_NoTruncationWhenLimitCoversFile(t *testing.T) {
	xmlData := `<root>
	<item>
		<name>a</name>
	</item>
	<item>
		<name>b</name>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier:        "item",
		MaxBytesForInference: int64(len(xmlData)),
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	// limit covers the whole file - InferSchema succeeds
	result, err := parser.InferSchema(ctx, reader)
	require.NoError(t, err)

	nameType, err := result.Schema.GetType("name")
	require.NoError(t, err)
	assert.Equal(t, types.String, nameType)
}

func TestXMLParser_InferSchema_TruncatedAfterCompleteRecord(t *testing.T) {
	xmlData := `<root>
	<item>
		<name>a</name>
	</item>
	<item>
		<name>b</name>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier:        "item",
		MaxBytesForInference: 40,
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	// LimitReader cuts after the first complete record - InferSchema still succeeds
	result, err := parser.InferSchema(ctx, reader)
	require.NoError(t, err)

	nameType, err := result.Schema.GetType("name")
	require.NoError(t, err)
	assert.Equal(t, types.String, nameType)
}

func TestXMLParser_InferSchema_MalformedAfterCompleteRecord(t *testing.T) {
	xmlData := `<root>
	<item>
		<name>Alice</name>
	</item>
	</not-root>
	`

	config := XMLConfig{
		RowIdentifier:        "item",
		MaxBytesForInference: 100,
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	// real syntax error after a complete record still fails discover
	_, err := parser.InferSchema(ctx, reader)
	require.Error(t, err)
}

func TestXMLParser_InferSchema_TruncatedBeforeAnyRecord(t *testing.T) {
	xmlData := `<root>
	<item>
		<name>a</name>
	</item>
	<item>
		<name>b</name>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier:        "item",
		MaxBytesForInference: 5,
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)

	// 5 bytes is only "<root" - InferSchema fails
	_, err := parser.InferSchema(ctx, reader)
	require.Error(t, err)
}

func TestXMLParser_StreamRecords_WholeDocument(t *testing.T) {
	xmlData := `<root>
	<id>1</id>
	<name>Alice</name>
	</root>`

	config := XMLConfig{
		RowIdentifier: "",
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	//one record under root name
	root, ok := records[0]["root"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "1", root["id"])
	assert.Equal(t, "Alice", root["name"])
}

func TestXMLParser_StreamRecords_RowIdentifier(t *testing.T) {
	xmlData := `<root>
	<order id="1001" status="NEW">
		<order_date>2024-08-01</order_date>
		<customer>
		<id>CUST_55</id>
		<name>Alice</name>
		</customer>
	</order>
	</root>`

	config := XMLConfig{
		RowIdentifier: "order",
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	//one row per order- attrs scalar, unique children strings, nested JSON string
	assert.Equal(t, "1001", records[0]["_id"])
	assert.Equal(t, "NEW", records[0]["_status"])
	assert.Equal(t, "2024-08-01", records[0]["order_date"])
	assert.Equal(t, `{"id":"CUST_55","name":"Alice"}`, records[0]["customer"])
}

func TestXMLParser_StreamRecords_NoMatchingRowIdentifier(t *testing.T) {
	xmlData := `<root>
	<name>Alice</name>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	//Stream succeeds with zerorecords (unlike InferSchema error)
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	assert.Len(t, records, 0)
}

func TestXMLParser_StreamRecords_Attributes(t *testing.T) {
	xmlData := `<root>
	<item id="1" type="a">
		<title>orders</title>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	assert.Equal(t, "1", records[0]["_id"])
	assert.Equal(t, "a", records[0]["_type"])
	assert.Equal(t, "orders", records[0]["title"])
}

func TestXMLParser_StreamRecords_AttrChildNameCollision(t *testing.T) {
	xmlData := `<root>
	<order id="attrval">
		<id>childval</id>
	</order>
	</root>`

	config := XMLConfig{
		RowIdentifier: "order",
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	//attr and child with same local name stay separate (_id, id)
	assert.Equal(t, "attrval", records[0]["_id"])
	assert.Equal(t, "childval", records[0]["id"])
}

func TestXMLParser_StreamRecords_AttrSameNameAsElementWithText(t *testing.T) {
	xmlData := `<root>
	<item>
		<name name="attr">
			textval
		</name>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}

	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	// nested <name> with attr+text is a JSON string
	assert.Equal(t, `{"_name":"attr","name":"textval"}`, records[0]["name"])
}

func TestXMLParser_StreamRecords_OverwriteSiblings(t *testing.T) {
	xmlData := `<root>
	<item>
		<tag>a</tag>
	</item>
	<item>
		<tag>a</tag>
		<tag>b</tag>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 2)

	// unique tag is a string, a second sibling overwrites
	assert.Equal(t, "a", records[0]["tag"])
	assert.Equal(t, "b", records[1]["tag"])
}

func TestXMLParser_StreamRecords_SkipXMLNSAttributes(t *testing.T) {
	xmlData := `<root>
	<h:order xmlns:h="http://h.ns" id="1">
		<h:price>10</h:price>
		<f:price xmlns:f="http://f.ns">20</f:price>
	</h:order>
	</root>`

	config := XMLConfig{
		RowIdentifier: "order",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	assert.Equal(t, "1", records[0]["_id"])
	assert.Equal(t, "10", records[0]["h_price"])
	assert.Equal(t, "20", records[0]["f_price"])
	assert.NotContains(t, records[0], "price")
	assert.NotContains(t, records[0], "_xmlns")
	assert.NotContains(t, records[0], "_h")
	assert.NotContains(t, records[0], "_f")
}

func TestXMLParser_StreamRecords_NonUTF8Encoding(t *testing.T) {
	xmlData := []byte("<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?>" +
		"<root><item><name>Caf\xe9</name></item></root>")

	config := XMLConfig{
		RowIdentifier: "item",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := bytes.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	assert.Equal(t, "Café", records[0]["name"])
}

func TestXMLParser_StreamRecords_EmptyLeavesAsNull(t *testing.T) {
	// empty / self-close / whitespace leaf is nil
	xmlData := `<root>
	<item>
		<str_col/>
		<empty_col></empty_col>
		<whitespace_col>   </whitespace_col>
		<empty_timestamp_col/>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	assert.Equal(t, nil, records[0]["str_col"])
	assert.Equal(t, nil, records[0]["empty_col"])
	assert.Equal(t, nil, records[0]["whitespace_col"])
	assert.Equal(t, nil, records[0]["empty_timestamp_col"])
}

func TestXMLParser_StreamRecords_EmptyTimestampIsNull(t *testing.T) {
	xmlData := `<root>
	<item>
		<created>2026-08-17T14:45:30Z</created>
	</item>
	<item>
		<created></created>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 2)

	assert.Equal(t, "2026-08-17T14:45:30Z", records[0]["created"])
	assert.Equal(t, nil, records[1]["created"])
	assert.NotEqual(t, "", records[1]["created"])
}

func TestXMLParser_StreamRecords_EmptyAttributeAsEmptyString(t *testing.T) {
	xmlData := `<root>
	<item id="">
		<name>a</name>
	</item>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 1)

	assert.Equal(t, "", records[0]["_id"])
	assert.Equal(t, "a", records[0]["name"])
}

func TestXMLParser_StreamRecords_EmptyRecordMidFile(t *testing.T) {
	xmlData := `<root>
	<item><name>a</name></item>
	<item/>
	<item><name>b</name></item>
	</root>`

	config := XMLConfig{
		RowIdentifier: "item",
	}
	stream := types.NewStream("test", "test", nil)
	parser := NewXMLParser(config, stream)

	ctx := context.Background()
	reader := strings.NewReader(xmlData)
	var records []map[string]any
	callback := func(_ context.Context, record map[string]any) error {
		records = append(records, record)
		return nil
	}
	err := parser.StreamRecords(ctx, reader, callback)
	require.NoError(t, err)
	require.Len(t, records, 3)

	assert.Equal(t, "a", records[0]["name"])
	assert.Empty(t, records[1])
	assert.Equal(t, "b", records[2]["name"])
}

func TestXMLParserInferSchema(t *testing.T) {
	testCases := []struct {
		name    string
		config  XMLConfig
		reader  io.Reader
		want    map[string]types.DataType
		wantErr string
	}{
		{
			name:    "a file that cannot be read fails",
			config:  XMLConfig{},
			reader:  iotest.ErrReader(errors.New("connection reset")),
			wantErr: "failed to read XML file: connection reset",
		},
		{
			name:   "a leaf left empty in every sampled row is typed string",
			config: XMLConfig{RowIdentifier: "item"},
			reader: strings.NewReader(`<root><item><name>Alice</name><note></note></item></root>`),
			want:   map[string]types.DataType{"name": types.String, "note": types.String},
		},
		{
			name:    "a whole document with broken markup fails",
			config:  XMLConfig{},
			reader:  strings.NewReader(`<root><a>1</b></root>`),
			wantErr: "failed to parse XML",
		},
		{
			name:    "a whole document with no element fails",
			config:  XMLConfig{},
			reader:  strings.NewReader(`<?xml version="1.0"?><!-- nothing here -->`),
			wantErr: "empty XML document",
		},
		{
			name:    "a whole document that opens with an end tag fails",
			config:  XMLConfig{},
			reader:  strings.NewReader(`</root>`),
			wantErr: "xml token error",
		},
		{
			name:   "an empty root is the document's only column, typed string",
			config: XMLConfig{},
			reader: strings.NewReader(`<root></root>`),
			want:   map[string]types.DataType{"root": types.String},
		},
		{
			name:   "a root holding only text is a string column",
			config: XMLConfig{},
			reader: strings.NewReader(`<root>hello</root>`),
			want:   map[string]types.DataType{"root": types.String},
		},
		{
			name:   "an empty row is sampled as a row with no fields",
			config: XMLConfig{RowIdentifier: "item"},
			reader: strings.NewReader(`<root><item/><item><name>Alice</name></item></root>`),
			want:   map[string]types.DataType{"name": types.String},
		},
		{
			name:   "a row cut off after a complete row keeps only the complete rows",
			config: XMLConfig{RowIdentifier: "item"},
			reader: strings.NewReader(`<root><item><name>Alice</name></item><item><city>Pune`),
			want:   map[string]types.DataType{"name": types.String},
		},
		{
			name:    "a first row with broken markup fails",
			config:  XMLConfig{RowIdentifier: "item"},
			reader:  strings.NewReader(`<root><item><name>Alice</nam></item></root>`),
			wantErr: "failed to parse XML",
		},
		{
			name:   "a row holding only text is keyed by the row tag",
			config: XMLConfig{RowIdentifier: "item"},
			reader: strings.NewReader(`<root><item>alpha</item><item>beta</item></root>`),
			want:   map[string]types.DataType{"item": types.String},
		},
		{
			name:   "comments and processing instructions inside a row are not columns",
			config: XMLConfig{RowIdentifier: "item"},
			reader: strings.NewReader(`<root><item><!-- note --><?pi x?><name>Alice</name></item></root>`),
			want:   map[string]types.DataType{"name": types.String},
		},
		{
			name:   "a default namespace declaration is not a column",
			config: XMLConfig{RowIdentifier: "item"},
			reader: strings.NewReader(`<root><item xmlns="urn:olake"><name>Alice</name></item></root>`),
			want:   map[string]types.DataType{"name": types.String},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := types.NewStream("xml", "xml", nil)
			_, err := NewXMLParser(tc.config, stream).InferSchema(context.Background(), tc.reader)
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

func TestXMLParserStreamRecords(t *testing.T) {
	testCases := []struct {
		name        string
		config      XMLConfig
		input       string
		canceled    bool
		callbackErr error
		want        []map[string]any
		wantErr     string
	}{
		{
			name:   "a whole document streams as one record keyed by its root",
			config: XMLConfig{},
			input:  `<root><id>1</id><name>Alice</name></root>`,
			want: []map[string]any{
				{"root": map[string]any{"id": "1", "name": "Alice"}},
			},
		},
		{
			name:     "a canceled context stops a whole document before it is read",
			config:   XMLConfig{},
			input:    `<root><id>1</id></root>`,
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
		{
			name:    "a whole document with no element fails",
			config:  XMLConfig{},
			input:   `<!-- nothing here -->`,
			wantErr: "failed to parse XML document: empty XML document",
		},
		{
			name:        "a callback error stops a whole document",
			config:      XMLConfig{},
			input:       `<root><id>1</id></root>`,
			callbackErr: errWriterClosed,
			wantErr:     "failed to process record: writer closed",
		},
		{
			name:     "a canceled context stops the rows before any row",
			config:   XMLConfig{RowIdentifier: "item"},
			input:    `<root><item><name>Alice</name></item></root>`,
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
		{
			name:    "broken markup after a row fails the stream after that row",
			config:  XMLConfig{RowIdentifier: "item"},
			input:   `<root><item><name>Alice</name></item></oops>`,
			want:    []map[string]any{{"name": "Alice"}},
			wantErr: "error reading XML token at record 1",
		},
		{
			name:    "a row with broken markup fails the stream at that row",
			config:  XMLConfig{RowIdentifier: "item"},
			input:   `<root><item><name>Alice</nam></item><item><name>Bob</name></item></root>`,
			wantErr: "error reading XML token at record 0",
		},
		{
			name:        "a callback error stops the rows",
			config:      XMLConfig{RowIdentifier: "item"},
			input:       `<root><item><name>Alice</name></item></root>`,
			callbackErr: errWriterClosed,
			wantErr:     "failed to process record: writer closed",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			parser := NewXMLParser(tc.config, types.NewStream("xml", "xml", nil))
			records, err := streamedRecords(ctx, parser, strings.NewReader(tc.input), tc.callbackErr)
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
