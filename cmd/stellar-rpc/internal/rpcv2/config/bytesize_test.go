package config

import (
	"testing"

	"github.com/pelletier/go-toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseByteSize(t *testing.T) {
	for in, want := range map[string]ByteSize{
		"0":           0,
		"1024":        1024,
		"268_435_456": 256 << 20,
		"512B":        512,
		"4KiB":        4 << 10,
		"256MiB":      256 << 20,
		"256 MiB":     256 << 20,
		"256mib":      256 << 20,
		"4GiB":        4 << 30,
		"2TiB":        2 << 40,
	} {
		got, err := ParseByteSize(in)
		require.NoError(t, err, in)
		assert.Equal(t, want, got, in)
	}
}

func TestParseByteSize_Rejects(t *testing.T) {
	for in, want := range map[string]string{
		"":         "empty",
		"MiB":      "whole number",
		"256MB":    `"MiB"`,
		"4G":       `"GiB"`,
		"1.5GiB":   "whole number",
		"10 bytes": "unknown unit",
		"-5":       "whole number",
		"_1_MiB":   "whole number",
	} {
		_, err := ParseByteSize(in)
		require.Error(t, err, in)
		assert.Contains(t, err.Error(), want, in)
	}
}

func TestByteSize_StringRoundTrips(t *testing.T) {
	for _, b := range []ByteSize{0, 1000, 1024, 256 << 20, 4 << 30, 3<<30 + 1} {
		got, err := ParseByteSize(b.String())
		require.NoError(t, err)
		assert.Equal(t, b, got)
	}
	assert.Equal(t, "256MiB", ByteSize(256<<20).String())
	assert.Equal(t, "1000B", ByteSize(1000).String())
}

func TestParseConfig_ByteSizesTakeNumbersOrUnits(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig + `
[service]
max_json_conversion_bytes = "128MiB"
max_response_bytes = 1048576
max_total_response_bytes = "2 GiB"
`))
	require.NoError(t, err)
	assert.Equal(t, ByteSize(128<<20), *cfg.Service.MaxJSONConversionBytes)
	assert.Equal(t, ByteSize(1<<20), *cfg.Service.MaxResponseBytes)
	assert.Equal(t, ByteSize(2<<30), *cfg.Service.MaxTotalResponseBytes)

	_, err = ParseConfig([]byte(minimalValidConfig + "\n[service]\nmax_response_bytes = \"1MB\"\n"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ambiguous")

	_, err = ParseConfig([]byte(minimalValidConfig + "\n[service]\nmax_response_bytes = -1\n"))
	require.Error(t, err)
}

func TestByteSize_PrintsAsUnitString(t *testing.T) {
	cfg, err := ParseConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	out, err := toml.Marshal(cfg)
	require.NoError(t, err)
	assert.Contains(t, string(out), `max_json_conversion_bytes = "256MiB"`)

	again, err := ParseConfig(out)
	require.NoError(t, err, "printed config must parse back")
	assert.Equal(t, *cfg.Service.MaxJSONConversionBytes, *again.Service.MaxJSONConversionBytes)
}

func TestApplyFlags_ByteSize(t *testing.T) {
	fs := newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{"--service.max_response_bytes=8MiB"}))
	cfg, err := DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	require.NoError(t, ApplyFlags(&cfg, fs))
	assert.Equal(t, ByteSize(8<<20), *cfg.Service.MaxResponseBytes)

	fs = newBoundFlagSet(t)
	require.NoError(t, fs.Parse([]string{"--service.max_response_bytes=8MB"}))
	cfg, err = DecodeConfig([]byte(minimalValidConfig))
	require.NoError(t, err)
	require.Error(t, ApplyFlags(&cfg, fs))
}
