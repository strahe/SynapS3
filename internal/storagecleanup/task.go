// Package storagecleanup owns durable cleanup task inputs. Cleanup adds a
// content's copies to the collecting removal batch of their data set, and
// removal runs each batch on its own.
package storagecleanup

import (
	"errors"
)

type Input struct {
	ContentID  int64 `json:"content_id"`
	Generation int64 `json:"generation"`
}

func ValidateInput(input Input) error {
	if input.ContentID < 1 || input.Generation < 1 {
		return errors.New("content_id and generation must be positive")
	}
	return nil
}
