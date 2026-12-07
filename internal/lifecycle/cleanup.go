package lifecycle

import (
	"errors"
	"fmt"
)

type Resource struct {
	Name  string
	Close func() error
}

func CloseReverse(cause error, resources ...Resource) error {
	result := cause
	for index := len(resources) - 1; index >= 0; index-- {
		resource := resources[index]
		if resource.Close == nil {
			continue
		}
		if err := resource.Close(); err != nil {
			result = errors.Join(result, fmt.Errorf("close %s: %w", resource.Name, err))
		}
	}
	return result
}
