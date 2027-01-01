//go:build !dev

package ui

import "embed"

//go:embed all:dist/.embed
var distFS embed.FS

// DistFS returns the embedded frontend assets.
func DistFS() embed.FS {
	return distFS
}
