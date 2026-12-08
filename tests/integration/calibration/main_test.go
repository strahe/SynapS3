//go:build integration

package calibration_test

import (
	"testing"

	"github.com/strahe/synaps3/internal/testpg"
)

func TestMain(m *testing.M) { testpg.Main(m) }
