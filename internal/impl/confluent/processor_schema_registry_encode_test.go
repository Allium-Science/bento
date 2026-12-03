package confluent

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

var noopReqSign = func(fs.FS, *http.Request) error { return nil }

func TestSchemaRegistryEncoderConfigParse(t *testing.T) {
	configTests := []struct {
		name            string
		config          string
		errContains     string
		expectedBaseURL string
	}{
		{
			name: "bad url",
			config: `
url: huh#%#@$u*not////::example.com
subject: foo
`,
			errContains: `failed to parse url`,
		},
		{
			name: "bad subject",
			config: `
url: http://example.com
subject: ${! bad interpolation }
`,
			errContains: `failed to parse interpolated field`,
		},
		{
			name: "use default period",
			config: `
url: http://example.com
subject: foo
`,
			expectedBaseURL: "http://example.com",
		},
		{
			name: "bad period",
			config: `
url: http://example.com
subject: foo
refresh_period: not a duration
`,
			errContains: "invalid duration",
		},
		{
			name: "url with base path",
			config: `
url: http://example.com/v1
subject: foo
`,
			expectedBaseURL: "http://example.com/v1",
		},
		{
			name: "url with basic auth",
			config: `
url: http://example.com/v1
basic_auth:
  enabled: true
  username: user
  password: pass
subject: foo
`,
			expectedBaseURL: "http://example.com/v1",
		},
	}

	spec := schemaRegistryEncoderConfig()
	env := service.NewEnvironment()
	for _, test := range configTests {
		t.Run(test.name, func(t *testing.T) {
			conf, err := spec.ParseYAML(test.config, env)
			require.NoError(t, err)

			e, err := newSchemaRegistryEncoderFromConfig(conf, service.MockResources())
			if e != nil {
				assert.Equal(t, test.expectedBaseURL, e.client.schemaRegistryBaseURL.String())
			}

			if err == nil {
				_ = e.Close(context.Background())
			}
			if test.errContains == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.errContains)
			}
		})
	}
}

func TestSchemaRegistryEncodeAvro(t *testing.T) {
	fooFirst, err := json.Marshal(struct {
		Schema string `json:"schema"`
		ID     int    `json:"id"`
	}{
		Schema: testSchema,
		ID:     3,
	})
	require.NoError(t, err)

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		if path == "/subjects/foo/versions/latest" {
			return fooFirst, nil
		}
		return nil, errors.New("nope")
	})

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, false, false, &http.Transport{}, time.Minute*10, time.Minute, service.MockResources())
	require.NoError(t, err)

	tests := []struct {
		name        string
		input       string
		output      string
		errContains string
	}{
		{
			name:   "successful message",
			input:  `{"Address":{"my.namespace.com.address":{"City":{"string":"foo"},"State":"bar"}},"Name":"foo","MaybeHobby":{"string":"dancing"}}`,
			output: "\x00\x00\x00\x00\x03\x06foo\x02\x02\x06foo\x06bar\x02\x0edancing",
		},
		{
			name:   "successful message null hobby",
			input:  `{"Address":{"my.namespace.com.address":{"City":{"string":"foo"},"State":"bar"}},"Name":"foo","MaybeHobby":null}`,
			output: "\x00\x00\x00\x00\x03\x06foo\x02\x02\x06foo\x06bar\x00",
		},
		{
			name:   "successful message no address and null hobby",
			input:  `{"Name":"foo","MaybeHobby":null}`,
			output: "\x00\x00\x00\x00\x03\x06foo\x00\x00",
		},
		{
			name:        "message doesnt match schema",
			input:       `{"Address":{"my.namespace.com.address":"not this","Name":"foo"}}`,
			errContains: "cannot decode textual union: cannot decode textual record",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			outBatches, err := encoder.ProcessBatch(
				context.Background(),
				service.MessageBatch{service.NewMessage([]byte(test.input))},
			)
			require.NoError(t, err)
			require.Len(t, outBatches, 1)
			require.Len(t, outBatches[0], 1)

			err = outBatches[0][0].GetError()
			if test.errContains != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.errContains)
			} else {
				require.NoError(t, err)

				b, err := outBatches[0][0].AsBytes()
				require.NoError(t, err)
				assert.Equal(t, test.output, string(b))
			}
		})
	}

	require.NoError(t, encoder.Close(context.Background()))
	encoder.cacheMut.Lock()
	assert.Empty(t, encoder.schemas)
	encoder.cacheMut.Unlock()
}

func TestSchemaRegistryEncodeAvroRawJSON(t *testing.T) {
	fooFirst, err := json.Marshal(struct {
		Schema string `json:"schema"`
		ID     int    `json:"id"`
	}{
		Schema: testSchema,
		ID:     3,
	})
	require.NoError(t, err)

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		if path == "/subjects/foo/versions/latest" {
			return fooFirst, nil
		}
		return nil, errors.New("nope")
	})

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, true, false, &http.Transport{}, time.Minute*10, time.Minute, service.MockResources())
	require.NoError(t, err)

	tests := []struct {
		name        string
		input       string
		output      string
		errContains string
	}{
		{
			name:   "successful message",
			input:  `{"Address":{"City":"foo","State":"bar"},"Name":"foo","MaybeHobby":"dancing"}`,
			output: "\x00\x00\x00\x00\x03\x06foo\x02\x02\x06foo\x06bar\x02\x0edancing",
		},
		{
			name:   "successful message null hobby",
			input:  `{"Address":{"City":"foo","State":"bar"},"Name":"foo","MaybeHobby":null}`,
			output: "\x00\x00\x00\x00\x03\x06foo\x02\x02\x06foo\x06bar\x00",
		},
		{
			name:   "successful message no address and null hobby",
			input:  `{"Name":"foo","MaybeHobby":null}`,
			output: "\x00\x00\x00\x00\x03\x06foo\x00\x00",
		},
		{
			name:        "message doesnt match schema",
			input:       `{"Address":{"City":"foo","State":30},"Name":"foo","MaybeHobby":null}`,
			errContains: "could not decode any json data in input",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			outBatches, err := encoder.ProcessBatch(
				context.Background(),
				service.MessageBatch{service.NewMessage([]byte(test.input))},
			)
			require.NoError(t, err)
			require.Len(t, outBatches, 1)
			require.Len(t, outBatches[0], 1)

			err = outBatches[0][0].GetError()
			if test.errContains != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.errContains)
			} else {
				require.NoError(t, err)

				b, err := outBatches[0][0].AsBytes()
				require.NoError(t, err)
				assert.Equal(t, test.output, string(b))
			}
		})
	}

	require.NoError(t, encoder.Close(context.Background()))
	encoder.cacheMut.Lock()
	assert.Empty(t, encoder.schemas)
	encoder.cacheMut.Unlock()
}

func TestSchemaRegistryEncodeAvroLogicalTypes(t *testing.T) {
	fooFirst, err := json.Marshal(struct {
		Schema string `json:"schema"`
		ID     int    `json:"id"`
	}{
		Schema: testSchemaLogicalTypes,
		ID:     4,
	})
	require.NoError(t, err)

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		if path == "/subjects/foo/versions/latest" {
			return fooFirst, nil
		}
		return nil, errors.New("nope")
	})

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, false, false, &http.Transport{}, time.Minute*10, time.Minute, service.MockResources())
	require.NoError(t, err)

	tests := []struct {
		name        string
		input       string
		output      string
		errContains string
	}{
		{
			name:   "successful message with logical types avro json",
			input:  `{"int_time_millis":{"int.time-millis":35245000},"long_time_micros":{"long.time-micros":20192000000000},"long_timestamp_micros":{"long.timestamp-micros":62135596800000000},"pos_0_33333333":{"bytes.decimal":"!"}}`,
			output: "\x00\x00\x00\x00\x04\x02\x90\xaf\xce!\x02\x80\x80揪\x97\t\x02\x80\x80\xde\xf2\xdf\xff\xdf\xdc\x01\x02\x02!",
		},
		{
			name:        "message doesnt match schema codec",
			input:       `{"int_time_millis":35245000,"long_time_micros":20192000000000,"long_timestamp_micros":null,"pos_0_33333333":"!"}`,
			errContains: "cannot decode textual union: expected:",
		},
		{
			name:        "message doesnt match schema",
			input:       `{"int_time_millis":{"long.time-millis":35245000},"long_time_micros":{"long.time-micros":20192000000000},"long_timestamp_micros":{"long.timestamp-micros":62135596800000000},"pos_0_33333333":{"bytes.decimal":"!"}}`,
			errContains: "cannot decode textual union: cannot decode textual map: cannot determine codec:",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			outBatches, err := encoder.ProcessBatch(
				context.Background(),
				service.MessageBatch{service.NewMessage([]byte(test.input))},
			)
			require.NoError(t, err)
			require.Len(t, outBatches, 1)
			require.Len(t, outBatches[0], 1)

			err = outBatches[0][0].GetError()
			if test.errContains != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.errContains)
			} else {
				require.NoError(t, err)

				b, err := outBatches[0][0].AsBytes()
				require.NoError(t, err)
				assert.Equal(t, test.output, string(b))
			}
		})
	}

	require.NoError(t, encoder.Close(context.Background()))
	encoder.cacheMut.Lock()
	assert.Empty(t, encoder.schemas)
	encoder.cacheMut.Unlock()
}

func TestSchemaRegistryEncodeAvroRawJSONLogicalTypes(t *testing.T) {
	fooFirst, err := json.Marshal(struct {
		Schema string `json:"schema"`
		ID     int    `json:"id"`
	}{
		Schema: testSchemaLogicalTypes,
		ID:     4,
	})
	require.NoError(t, err)

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		if path == "/subjects/foo/versions/latest" {
			return fooFirst, nil
		}
		return nil, errors.New("nope")
	})

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, true, false, &http.Transport{}, time.Minute*10, time.Minute, service.MockResources())
	require.NoError(t, err)

	tests := []struct {
		name        string
		input       string
		output      string
		errContains string
	}{
		{
			name:   "successful message with logical types raw json",
			input:  `{"int_time_millis":35245000,"long_time_micros":20192000000000,"long_timestamp_micros":62135596800000000,"pos_0_33333333":"!"}`,
			output: "\x00\x00\x00\x00\x04\x02\x90\xaf\xce!\x02\x80\x80揪\x97\t\x02\x80\x80\xde\xf2\xdf\xff\xdf\xdc\x01\x02\x02!",
		},
		{
			name:        "message doesnt match schema codec",
			input:       `{"int_time_millis":{"int.time-millis":35245000},"long_time_micros":{"long.time-micros":20192000000000},"long_timestamp_micros":{"long.timestamp-micros":62135596800000000},"pos_0_33333333":{"bytes.decimal":"!"}}`,
			errContains: "could not decode any json data in input",
		},
		{
			name:        "message doesnt match schema",
			input:       `{"int_time_millis":"35245000","long_time_micros":20192000000000,"long_timestamp_micros":62135596800000000,"pos_0_33333333":"!"}`,
			errContains: "could not decode any json data in input",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			outBatches, err := encoder.ProcessBatch(
				context.Background(),
				service.MessageBatch{service.NewMessage([]byte(test.input))},
			)
			require.NoError(t, err)
			require.Len(t, outBatches, 1)
			require.Len(t, outBatches[0], 1)

			err = outBatches[0][0].GetError()
			if test.errContains != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.errContains)
			} else {
				require.NoError(t, err)

				b, err := outBatches[0][0].AsBytes()
				require.NoError(t, err)
				assert.Equal(t, test.output, string(b))
			}
		})
	}

	require.NoError(t, encoder.Close(context.Background()))
	encoder.cacheMut.Lock()
	assert.Empty(t, encoder.schemas)
	encoder.cacheMut.Unlock()
}

func TestSchemaRegistryEncodeClearExpired(t *testing.T) {
	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		return nil, fmt.Errorf("nope")
	})

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, false, false, &http.Transport{}, time.Minute*10, time.Minute, service.MockResources())
	require.NoError(t, err)
	require.NoError(t, encoder.Close(context.Background()))

	tStale := time.Now().Add(-time.Hour).Unix()
	tNotStale := time.Now().Unix()
	tNearlyStale := time.Now().Add(-(schemaStaleAfter / 2)).Unix()

	encoder.cacheMut.Lock()
	encoder.schemas = map[string]*cachedSchemaEncoder{
		"5":  {lastUsedUnixSeconds: tStale, lastUpdatedUnixSeconds: tNotStale},
		"10": {lastUsedUnixSeconds: tNotStale, lastUpdatedUnixSeconds: tNotStale},
		"15": {lastUsedUnixSeconds: tNearlyStale, lastUpdatedUnixSeconds: tNotStale},
	}
	encoder.cacheMut.Unlock()

	encoder.refreshEncoders()

	encoder.cacheMut.Lock()
	assert.Equal(t, map[string]*cachedSchemaEncoder{
		"10": {lastUsedUnixSeconds: tNotStale, lastUpdatedUnixSeconds: tNotStale},
		"15": {lastUsedUnixSeconds: tNearlyStale, lastUpdatedUnixSeconds: tNotStale},
	}, encoder.schemas)
	encoder.cacheMut.Unlock()
}

func TestSchemaRegistryEncodeRefresh(t *testing.T) {
	fooFirst, err := json.Marshal(struct {
		Schema string `json:"schema"`
		ID     int    `json:"id"`
	}{
		Schema: testSchema,
		ID:     2,
	})
	require.NoError(t, err)

	barFirst, err := json.Marshal(struct {
		Schema string `json:"schema"`
		ID     int    `json:"id"`
	}{
		Schema: testSchema,
		ID:     12,
	})
	require.NoError(t, err)

	var fooReqs, barReqs int32
	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		switch path {
		case "/subjects/foo/versions/latest":
			atomic.AddInt32(&fooReqs, 1)
			return fooFirst, nil
		case "/subjects/bar/versions/latest":
			atomic.AddInt32(&barReqs, 1)
			return barFirst, nil
		}
		return nil, errors.New("nope")
	})

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, false, false, &http.Transport{}, time.Minute*10, time.Minute, service.MockResources())
	require.NoError(t, err)
	require.NoError(t, encoder.Close(context.Background()))

	tStale := time.Now().Add(-time.Hour).Unix()
	tNotStale := time.Now().Unix()
	tNearlyStale := time.Now().Add(-(schemaStaleAfter / 2)).Unix()

	encoder.nowFn = func() time.Time {
		return time.Unix(tNotStale, 0)
	}

	encoder.cacheMut.Lock()
	encoder.schemas = map[string]*cachedSchemaEncoder{
		"foo": {
			lastUsedUnixSeconds:    tNotStale,
			lastUpdatedUnixSeconds: tStale,
			id:                     1,
		},
		"bar": {
			lastUsedUnixSeconds:    tNotStale,
			lastUpdatedUnixSeconds: tNearlyStale,
			id:                     11,
		},
	}
	encoder.cacheMut.Unlock()

	assert.Equal(t, int32(0), atomic.LoadInt32(&fooReqs))
	assert.Equal(t, int32(0), atomic.LoadInt32(&barReqs))

	encoder.refreshEncoders()

	encoder.cacheMut.Lock()
	encoder.schemas["foo"].encoder = nil
	assert.Equal(t, map[string]*cachedSchemaEncoder{
		"foo": {
			lastUsedUnixSeconds:    tNotStale,
			lastUpdatedUnixSeconds: tNotStale,
			id:                     2,
		},
		"bar": {
			lastUsedUnixSeconds:    tNotStale,
			lastUpdatedUnixSeconds: tNearlyStale,
			id:                     11,
		},
	}, encoder.schemas)
	encoder.schemas["bar"].lastUpdatedUnixSeconds = tStale
	encoder.cacheMut.Unlock()

	assert.Equal(t, int32(1), atomic.LoadInt32(&fooReqs))
	assert.Equal(t, int32(0), atomic.LoadInt32(&barReqs))

	encoder.refreshEncoders()

	encoder.cacheMut.Lock()
	encoder.schemas["bar"].encoder = nil
	assert.Equal(t, map[string]*cachedSchemaEncoder{
		"foo": {
			lastUsedUnixSeconds:    tNotStale,
			lastUpdatedUnixSeconds: tNotStale,
			id:                     2,
		},
		"bar": {
			lastUsedUnixSeconds:    tNotStale,
			lastUpdatedUnixSeconds: tNotStale,
			id:                     12,
		},
	}, encoder.schemas)
	encoder.cacheMut.Unlock()

	assert.Equal(t, int32(1), atomic.LoadInt32(&fooReqs))
	assert.Equal(t, int32(1), atomic.LoadInt32(&barReqs))
}

// fakeRegistry serves a single Avro schema for subject "foo" whose id, and
// availability, can be changed between requests.
type fakeRegistry struct {
	reqs atomic.Int32
	id   atomic.Int32
	down atomic.Bool
	url  string

	// onRequest, when set, runs while a schema request is being served.
	onRequest atomic.Pointer[func()]
}

func newFakeRegistry(t *testing.T, id int32) *fakeRegistry {
	t.Helper()
	r := &fakeRegistry{}
	r.id.Store(id)
	r.url = runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		if path != "/subjects/foo/versions/latest" {
			return nil, errors.New("nope")
		}
		r.reqs.Add(1)
		if fn := r.onRequest.Load(); fn != nil {
			(*fn)()
		}
		if r.down.Load() {
			return nil, errors.New("registry unavailable")
		}
		return json.Marshal(struct {
			Schema string `json:"schema"`
			ID     int32  `json:"id"`
		}{
			Schema: testSchema,
			ID:     r.id.Load(),
		})
	})
	return r
}

// newClockedEncoder returns an encoder for subject "foo" with its background
// refresh loop stopped, driven by the returned fake clock.
func newClockedEncoder(t *testing.T, registryURL string, refreshPeriod time.Duration) (*schemaRegistryEncoder, *time.Time) {
	t.Helper()

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(registryURL, noopReqSign, nil, subj, false, false, &http.Transport{}, refreshPeriod, time.Minute, service.MockResources())
	require.NoError(t, err)
	require.NoError(t, encoder.Close(context.Background()))

	now := time.Unix(1_000_000, 0)
	encoder.nowFn = func() time.Time { return now }
	return encoder, &now
}

func encodeFoo(t *testing.T, encoder *schemaRegistryEncoder) ([]byte, error) {
	t.Helper()

	outBatches, err := encoder.ProcessBatch(
		context.Background(),
		service.MessageBatch{service.NewMessage([]byte(`{"Name":"foo","MaybeHobby":null}`))},
	)
	require.NoError(t, err)
	require.Len(t, outBatches, 1)
	require.Len(t, outBatches[0], 1)
	if err := outBatches[0][0].GetError(); err != nil {
		return nil, err
	}
	return outBatches[0][0].AsBytes()
}

func schemaCached(encoder *schemaRegistryEncoder, subject string) bool {
	encoder.cacheMut.RLock()
	defer encoder.cacheMut.RUnlock()
	_, ok := encoder.schemas[subject]
	return ok
}

func TestSchemaRegistryEncodeInUseNotPurged(t *testing.T) {
	registry := newFakeRegistry(t, 3)
	refreshPeriod := 10 * time.Minute
	encoder, now := newClockedEncoder(t, registry.url, refreshPeriod)

	// Encode every 30s for 35 minutes, running the refresh pass after each
	// message as the background loop would.
	start := *now
	lastFetch := *now
	_, err := encodeFoo(t, encoder)
	require.NoError(t, err)
	seenReqs := registry.reqs.Load()
	require.Equal(t, int32(1), seenReqs)
	for elapsed := time.Duration(0); elapsed <= 35*time.Minute; elapsed += 30 * time.Second {
		*now = start.Add(elapsed)

		_, err = encodeFoo(t, encoder)
		require.NoError(t, err)
		encoder.refreshEncoders()

		require.True(t, schemaCached(encoder, "foo"), "entry in use was purged at %v", elapsed)

		reqs := registry.reqs.Load()
		if reqs != seenReqs {
			require.Greater(t, now.Sub(lastFetch), refreshPeriod, "fetched within the refresh period at %v", elapsed)
			lastFetch = *now
			seenReqs = reqs
		}
	}

	// One initial fetch, then at most one per elapsed refresh period.
	assert.GreaterOrEqual(t, seenReqs, int32(1))
	assert.LessOrEqual(t, seenReqs, int32(1+35*time.Minute/refreshPeriod))
}

func TestSchemaRegistryEncodeInUseSurvivesRegistryOutage(t *testing.T) {
	registry := newFakeRegistry(t, 3)
	encoder, now := newClockedEncoder(t, registry.url, 10*time.Minute)
	start := *now

	out, err := encodeFoo(t, encoder)
	require.NoError(t, err)
	assert.Equal(t, "\x00\x00\x00\x00\x03", string(out[:5]))

	registry.down.Store(true)

	for elapsed := 30 * time.Second; elapsed <= 35*time.Minute; elapsed += 30 * time.Second {
		*now = start.Add(elapsed)

		out, err := encodeFoo(t, encoder)
		require.NoError(t, err, "at %v", elapsed)
		assert.Equal(t, "\x00\x00\x00\x00\x03", string(out[:5]))
		encoder.refreshEncoders()
	}
}

func TestSchemaRegistryEncodeInUsePicksUpNewSchema(t *testing.T) {
	registry := newFakeRegistry(t, 3)
	refreshPeriod := 10 * time.Minute
	encoder, now := newClockedEncoder(t, registry.url, refreshPeriod)
	start := *now

	out, err := encodeFoo(t, encoder)
	require.NoError(t, err)
	assert.Equal(t, "\x00\x00\x00\x00\x03", string(out[:5]))

	registry.id.Store(4)

	var sawNew bool
	for elapsed := 30 * time.Second; elapsed <= 35*time.Minute; elapsed += 30 * time.Second {
		*now = start.Add(elapsed)

		out, err := encodeFoo(t, encoder)
		require.NoError(t, err)
		encoder.refreshEncoders()

		switch string(out[:5]) {
		case "\x00\x00\x00\x00\x03":
			require.False(t, sawNew, "old schema id used after the new one at %v", elapsed)
			require.LessOrEqual(t, elapsed, refreshPeriod+30*time.Second, "refresh did not apply in time")
		case "\x00\x00\x00\x00\x04":
			sawNew = true
		default:
			t.Fatalf("unexpected header %q", out[:5])
		}
		require.True(t, schemaCached(encoder, "foo"))
	}
	assert.True(t, sawNew)
}

func TestSchemaRegistryEncodeIdlePurgedDuringRefreshes(t *testing.T) {
	registry := newFakeRegistry(t, 3)
	encoder, now := newClockedEncoder(t, registry.url, time.Minute)
	start := *now

	_, err := encodeFoo(t, encoder)
	require.NoError(t, err)

	// Refreshes run every minute but the entry is never used again, so they
	// must not count as use.
	for elapsed := time.Minute; elapsed <= schemaStaleAfter+2*time.Minute; elapsed += time.Minute {
		*now = start.Add(elapsed)
		encoder.refreshEncoders()

		if elapsed <= schemaStaleAfter {
			require.True(t, schemaCached(encoder, "foo"), "idle entry purged early at %v", elapsed)
		}
	}
	assert.Greater(t, registry.reqs.Load(), int32(1), "refreshes should have run")
	assert.False(t, schemaCached(encoder, "foo"))
}

func TestSchemaRegistryEncodeRefreshAfterCloseDoesNotRestoreEntry(t *testing.T) {
	registry := newFakeRegistry(t, 3)
	encoder, now := newClockedEncoder(t, registry.url, time.Minute)

	_, err := encodeFoo(t, encoder)
	require.NoError(t, err)
	require.True(t, schemaCached(encoder, "foo"))

	// Close the encoder whilst the refresh fetch is in flight. The refresh
	// holds only the request lock at that point, so Close can take the cache
	// lock.
	closeFn := func() { require.NoError(t, encoder.Close(context.Background())) }
	registry.onRequest.Store(&closeFn)

	*now = now.Add(2 * time.Minute)
	encoder.refreshEncoders()

	assert.False(t, schemaCached(encoder, "foo"))
}

func TestSchemaRegistryEncodeJSON(t *testing.T) {
	fooFirst, err := json.Marshal(struct {
		Schema     string `json:"schema"`
		SchemaType string `json:"schemaType"`
		ID         int    `json:"id"`
	}{
		Schema:     testJSONSchema,
		SchemaType: "JSON",
		ID:         3,
	})
	require.NoError(t, err)

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		if path == "/subjects/foo/versions/latest" {
			return fooFirst, nil
		}
		return nil, errors.New("nope")
	})

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, false, false, &http.Transport{}, time.Minute*10, time.Minute, service.MockResources())
	require.NoError(t, err)

	tests := []struct {
		name        string
		input       string
		output      string
		errContains string
	}{
		{
			name:   "successful message",
			input:  `{"Address":{"City":"foo","State":"bar"},"Name":"foo","MaybeHobby":"dancing"}`,
			output: "\x00\x00\x00\x00\x03{\"Address\":{\"City\":\"foo\",\"State\":\"bar\"},\"Name\":\"foo\",\"MaybeHobby\":\"dancing\"}",
		},
		{
			name:   "successful message null hobby",
			input:  `{"Address":{"City": "foo","State":"bar"},"Name":"foo","MaybeHobby":null}`,
			output: "\x00\x00\x00\x00\x03{\"Address\":{\"City\": \"foo\",\"State\":\"bar\"},\"Name\":\"foo\",\"MaybeHobby\":null}",
		},
		{
			name:   "successful message no address and null hobby",
			input:  `{"Name":"foo","MaybeHobby":null}`,
			output: "\x00\x00\x00\x00\x03{\"Name\":\"foo\",\"MaybeHobby\":null}",
		},
		{
			name:        "message doesnt match schema",
			input:       `{"Address":"not this","Name":"foo"}`,
			errContains: "json message does not conform to schema",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			outBatches, err := encoder.ProcessBatch(
				context.Background(),
				service.MessageBatch{service.NewMessage([]byte(test.input))},
			)
			require.NoError(t, err)
			require.Len(t, outBatches, 1)
			require.Len(t, outBatches[0], 1)

			err = outBatches[0][0].GetError()
			if test.errContains != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.errContains)
			} else {
				require.NoError(t, err)

				b, err := outBatches[0][0].AsBytes()
				require.NoError(t, err)
				assert.Equal(t, test.output, string(b))
			}
		})
	}

	require.NoError(t, encoder.Close(context.Background()))
	encoder.cacheMut.Lock()
	assert.Empty(t, encoder.schemas)
	encoder.cacheMut.Unlock()
}

func TestSchemaRegistryEncodeJSONConstantRefreshes(t *testing.T) {
	if m := flag.Lookup("test.run").Value.String(); m != t.Name() {
		t.Skip()
	}

	fooID := int64(1)
	nextFoo := func() []byte {
		t.Helper()
		fooData, err := json.Marshal(struct {
			Schema     string `json:"schema"`
			SchemaType string `json:"schemaType"`
			ID         int64  `json:"id"`
		}{
			Schema:     testJSONSchema,
			SchemaType: "JSON",
			ID:         atomic.AddInt64(&fooID, 1),
		})
		require.NoError(t, err)
		return fooData
	}

	urlStr := runSchemaRegistryServer(t, func(path string) ([]byte, error) {
		if path == "/subjects/foo/versions/latest" {
			return nextFoo(), nil
		}
		return nil, errors.New("nope")
	})

	subj, err := service.NewInterpolatedString("foo")
	require.NoError(t, err)

	encoder, err := newSchemaRegistryEncoder(urlStr, noopReqSign, nil, subj, false, false, &http.Transport{}, time.Millisecond, time.Millisecond*10, service.MockResources())
	require.NoError(t, err)

	input := `{"Address":{"City":"foo","State":"bar"},"Name":"foo","MaybeHobby":"dancing"}`
	outputPrefix := "\x00\x00\x00"
	outputSuffix := "{\"Address\":{\"City\":\"foo\",\"State\":\"bar\"},\"Name\":\"foo\",\"MaybeHobby\":\"dancing\"}"

	tStarted := time.Now()

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			for time.Since(tStarted) <= (time.Second * 300) {

				outBatches, err := encoder.ProcessBatch(
					context.Background(),
					service.MessageBatch{service.NewMessage([]byte(input))},
				)
				require.NoError(t, err)
				require.Len(t, outBatches, 1)
				require.Len(t, outBatches[0], 1)

				err = outBatches[0][0].GetError()
				require.NoError(t, err)

				b, err := outBatches[0][0].AsBytes()
				require.NoError(t, err)
				require.True(t, strings.HasPrefix(string(b), outputPrefix), string(b))
				require.True(t, strings.HasSuffix(string(b), outputSuffix), string(b))
			}
		})
	}

	wg.Wait()

	require.NoError(t, encoder.Close(context.Background()))
	encoder.cacheMut.Lock()
	assert.Empty(t, encoder.schemas)
	encoder.cacheMut.Unlock()
}
