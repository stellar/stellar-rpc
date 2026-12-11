package harness

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOutput(t *testing.T) {
	ctx := context.Background()

	out, err := Output(ctx, strings.NewReader("  token\n"), "cat")
	require.NoError(t, err)
	require.Equal(t, "token", out)

	_, err = Output(ctx, nil, "sh", "-c", "echo boom >&2; exit 3")
	require.ErrorContains(t, err, "sh -c echo boom >&2; exit 3: exit status 3: boom")
}
