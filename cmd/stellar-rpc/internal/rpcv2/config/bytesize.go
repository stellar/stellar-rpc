package config

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// ByteSize is a size in bytes. In the config file and on the command line it
// is either a plain number of bytes (268435456) or a string with a binary unit
// ("256MiB"). The units are B, KiB, MiB, GiB and TiB, powers of 1024, in any
// letter case, with optional space before the unit.
//
// Decimal units (KB, MB, GB, TB) are rejected rather than guessed: "MB" means
// 10^6 bytes to some readers and 2^20 to others, and the config should not
// have to pick. Fractions ("1.5GiB") are rejected too; write "1536MiB".
//
//nolint:recvcheck // value receivers print and marshal; the pointer receiver unmarshals
type ByteSize uint64

type byteUnit struct {
	name string
	mult uint64
}

// byteUnits are the accepted units, largest first, so String picks the
// largest exact one.
func byteUnits() []byteUnit {
	return []byteUnit{{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"B", 1}}
}

// ParseByteSize parses a byte count with an optional binary unit.
func ParseByteSize(s string) (ByteSize, error) {
	t := strings.TrimSpace(s)
	if t == "" {
		return 0, errors.New("empty byte size")
	}
	if t[0] < '0' || t[0] > '9' {
		return 0, fmt.Errorf("byte size %q must start with a whole number, such as \"256MiB\"", s)
	}
	end := 0
	for end < len(t) && (t[end] >= '0' && t[end] <= '9' || t[end] == '_') {
		end++
	}
	digits, unit := strings.ReplaceAll(t[:end], "_", ""), strings.TrimSpace(t[end:])
	if digits == "" {
		return 0, fmt.Errorf("byte size %q must start with a whole number, such as \"256MiB\"", s)
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("byte size %q: %w", s, err)
	}
	if unit == "" {
		return ByteSize(n), nil
	}
	mult, err := unitMultiplier(s, unit)
	if err != nil {
		return 0, err
	}
	if n > math.MaxUint64/mult {
		return 0, fmt.Errorf("byte size %q is too large", s)
	}
	return ByteSize(n * mult), nil
}

// unitMultiplier returns the bytes in one unit, or an error naming what to
// write instead. s is the whole input, for the message.
func unitMultiplier(s, unit string) (uint64, error) {
	for _, u := range byteUnits() {
		if strings.EqualFold(unit, u.name) {
			return u.mult, nil
		}
	}
	switch strings.ToUpper(unit) {
	case "KB", "MB", "GB", "TB", "K", "M", "G", "T":
		return 0, fmt.Errorf("byte size %q: %q is ambiguous; use a binary unit such as %q (1024-based) or a plain byte count",
			s, unit, strings.ToUpper(unit[:1])+"iB")
	}
	if strings.HasPrefix(unit, ".") {
		return 0, fmt.Errorf("byte size %q must be a whole number; use a smaller unit instead of a fraction", s)
	}
	return 0, fmt.Errorf("byte size %q has unknown unit %q; use B, KiB, MiB, GiB or TiB", s, unit)
}

// UnmarshalTOML accepts a TOML integer (bytes) or a string (see ByteSize).
func (b *ByteSize) UnmarshalTOML(v any) error {
	switch x := v.(type) {
	case int64:
		if x < 0 {
			return fmt.Errorf("byte size %d must not be negative", x)
		}
		*b = ByteSize(x)
		return nil
	case string:
		parsed, err := ParseByteSize(x)
		if err != nil {
			return err
		}
		*b = parsed
		return nil
	}
	return fmt.Errorf("byte size must be a number of bytes or a string such as \"256MiB\"; got %T", v)
}

// String prints the size in the largest binary unit that divides it exactly,
// so 268435456 prints as "256MiB" and 1000 as "1000B". Zero prints as "0",
// the "no limit" value the config uses.
func (b ByteSize) String() string {
	if b == 0 {
		return "0"
	}
	for _, u := range byteUnits() {
		if uint64(b)%u.mult == 0 {
			return strconv.FormatUint(uint64(b)/u.mult, 10) + u.name
		}
	}
	return strconv.FormatUint(uint64(b), 10) + "B"
}

// MarshalText prints the String form, so --print-runtime-config shows "256MiB"
// and its output parses back to the same value.
func (b ByteSize) MarshalText() ([]byte, error) { return []byte(b.String()), nil }
